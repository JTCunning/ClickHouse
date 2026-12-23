#include <Storages/TimeSeries/TimeSeriesSampleAccumulator.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <Core/TimeSeries/TimeSeriesTimestampLimits.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesID.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/detectTimeSeriesHistogramResets.h>
#include <Storages/TimeSeries/getTimeSeriesBucket.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <Storages/TimeSeries/validateTimeSeriesHistograms.h>
#include <Common/transformEndianness.h>
#include <base/sort.h>

#include <algorithm>
#include <chrono>
#include <ranges>


namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_on_insert;
}

namespace TimeSeriesSetting
{
    extern const TimeSeriesSettingsUInt64 native_histogram_bucket_limit;
    extern const TimeSeriesSettingsUInt64 recent_samples_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 samples_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 tags_bucket_step_seconds;
    extern const TimeSeriesSettingsMap tags_to_columns;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int QUERY_WAS_CANCELLED;
}

UInt128 hashTimeSeriesTagString(std::string_view value)
{
    return sipHash128(value.data(), value.size());
}

UInt128 combineTimeSeriesSipHash128(UInt128 h1, UInt128 h2)
{
    transformEndianness<std::endian::little>(h1);
    transformEndianness<std::endian::little>(h2);
    const UInt128 hashes[2]{h1, h2};
    return sipHash128(reinterpret_cast<const char *>(hashes), sizeof(hashes));
}

UInt128 hashSortedTimeSeriesTagPairHashes(std::span<const UInt128> pair_hashes)
{
    UInt128 hash = UInt128{intHash32<0x75D9543DE018BF45ULL>(pair_hashes.size())};
    for (const UInt128 & pair_hash : pair_hashes)
        hash = combineTimeSeriesSipHash128(hash, pair_hash);
    return hash;
}

TimeSeriesSeriesID computeDefaultTimeSeriesID(
    std::string_view metric_name,
    std::span<const std::pair<std::string_view, std::string_view>> sorted_tags)
{
    VectorWithMemoryTracking<UInt128> pair_hashes;
    pair_hashes.reserve(sorted_tags.size());
    for (const auto & [key, value] : sorted_tags)
        pair_hashes.push_back(combineTimeSeriesSipHash128(hashTimeSeriesTagString(key), hashTimeSeriesTagString(value)));

    return TimeSeriesSeriesID{
        .metric_name_hash = sipHash64(metric_name.data(), metric_name.size()),
        .tags_hash = UUID{hashSortedTimeSeriesTagPairHashes(pair_hashes)},
    };
}

namespace
{
    DataTypePtr makeSamplesArrayType(const DataTypePtr & timestamp_type, const DataTypePtr & value_type)
    {
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(
            DataTypes{timestamp_type, value_type},
            Strings{TimeSeriesColumnNames::Timestamp, TimeSeriesColumnNames::Value}));
    }

    size_t estimateHistogramBytes(const TimeSeriesHistogramSampleData & h)
    {
        return sizeof(TimeSeriesHistogramSampleData)
            + (h.positive.size() + h.negative.size()) * sizeof(TimeSeriesHistogramBucketPair)
            + h.custom_values.size() * sizeof(Float64);
    }

    size_t estimateTagRowBytes(const TimeSeriesTagRowEntry & row)
    {
        size_t bytes = sizeof(TimeSeriesTagRowEntry) + row.metric_name.size();
        for (const auto & [k, v] : row.sorted_tags)
            bytes += k.size() + v.size() + sizeof(std::pair<String, String>);
        return bytes;
    }

    void appendHistogramSampleToColumns(
        const TimeSeriesHistogramSampleData & sample,
        TimeSeriesHistogramsColumnsMutableView & view,
        ColumnInt32::Container & pos_int_idx,
        ColumnInt64::Container & pos_int_cnt,
        ColumnArray::Offsets & pos_int_off,
        ColumnInt32::Container & neg_int_idx,
        ColumnInt64::Container & neg_int_cnt,
        ColumnArray::Offsets & neg_int_off,
        ColumnInt32::Container & pos_flt_idx,
        ColumnFloat64::Container & pos_flt_cnt,
        ColumnArray::Offsets & pos_flt_off,
        ColumnInt32::Container & neg_flt_idx,
        ColumnFloat64::Container & neg_flt_cnt,
        ColumnArray::Offsets & neg_flt_off,
        ColumnFloat64::Container & custom_vals,
        ColumnArray::Offsets & custom_off)
    {
        assert_cast<ColumnDecimal<DateTime64> &>(view.timestamps).getData().push_back(DateTime64{sample.timestamp});
        view.is_float.insertValue(sample.is_float ? 1 : 0);
        view.counter_reset_hint.insertValue(static_cast<Int8>(sample.counter_reset_hint));
        view.schema.insertValue(sample.schema);
        view.zero_threshold.insertValue(sample.zero_threshold);
        view.sum.insertValue(sample.sum);

        custom_vals.insert(sample.custom_values.begin(), sample.custom_values.end());
        custom_off.push_back(custom_vals.size());

        if (sample.is_float)
        {
            view.count_int.insertValue(0);
            view.zero_count_int.insertValue(0);
            view.count_float.insertValue(sample.count_float);
            view.zero_count_float.insertValue(sample.zero_count_float);
            pos_int_off.push_back(pos_int_idx.size());
            neg_int_off.push_back(neg_int_idx.size());
            for (const auto & pair : sample.positive)
            {
                pos_flt_idx.push_back(pair.index);
                pos_flt_cnt.push_back(pair.count_float);
            }
            pos_flt_off.push_back(pos_flt_idx.size());
            for (const auto & pair : sample.negative)
            {
                neg_flt_idx.push_back(pair.index);
                neg_flt_cnt.push_back(pair.count_float);
            }
            neg_flt_off.push_back(neg_flt_idx.size());
        }
        else
        {
            view.count_int.insertValue(sample.count_int);
            view.zero_count_int.insertValue(sample.zero_count_int);
            view.count_float.insertValue(0);
            view.zero_count_float.insertValue(0);
            for (const auto & pair : sample.positive)
            {
                pos_int_idx.push_back(pair.index);
                pos_int_cnt.push_back(pair.count_int);
            }
            pos_int_off.push_back(pos_int_idx.size());
            for (const auto & pair : sample.negative)
            {
                neg_int_idx.push_back(pair.index);
                neg_int_cnt.push_back(pair.count_int);
            }
            neg_int_off.push_back(neg_int_idx.size());
            pos_flt_off.push_back(pos_flt_idx.size());
            neg_flt_off.push_back(neg_flt_idx.size());
        }
    }
}

bool TimeSeriesSampleAccumulator::isFastPathCompatible(const StorageTimeSeries & storage, const ContextPtr & context)
{
    const auto settings = storage.getStorageSettings();
    if (!settings || !settings->hasBucketedSamples() || !settings->hasBucketedTags())
        return false;

    auto tags_target = storage.tryGetTargetTable(ViewTarget::Tags, context);
    if (!tags_target)
        return false;

    auto tags_meta = tags_target->getInMemoryMetadataPtr(context, false);
    if (!tags_meta || !tags_meta->columns.has(TimeSeriesColumnNames::ID))
        return false;

    const auto & id_col = tags_meta->columns.get(TimeSeriesColumnNames::ID);
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(id_col.type.get());
    if (!tuple_type || tuple_type->getElements().size() != 2)
        return false;

    if (!WhichDataType(tuple_type->getElement(0)).isUInt64() || !WhichDataType(tuple_type->getElement(1)).isUUID())
        return false;

    if (id_col.default_desc.expression)
    {
        auto expected = TimeSeriesID::tryGetDefaultExpression(id_col.type);
        if (!expected || id_col.default_desc.expression->formatForLogging() != expected->formatForLogging())
            return false;
    }

    auto outer_meta = storage.getInMemoryMetadataPtr(context, false);
    const auto * samples_col_name = TimeSeriesColumnNames::getOuterSamples(storage.getVersion());
    auto [ts_type, val_type] = splitTimeSeriesType(outer_meta->columns.get(samples_col_name).type);
    return isDateTime64(ts_type) && WhichDataType(val_type).isFloat64();
}

TimeSeriesSampleAccumulator::TimeSeriesSampleAccumulator(StorageTimeSeries & storage_, ContextPtr global_context_, Config config_)
    : storage(storage_)
    , global_context(std::move(global_context_))
    , config(config_)
    , log(getLogger("TimeSeriesSampleAccumulator"))
{
    initTableLayout(global_context);
    flush_thread.emplace([this] { backgroundFlushLoop(); });
}

TimeSeriesSampleAccumulator::TimeSeriesSampleAccumulator(StorageTimeSeries & storage_, ContextPtr global_context_)
    : TimeSeriesSampleAccumulator(storage_, std::move(global_context_), Config{})
{
}

TimeSeriesSampleAccumulator::~TimeSeriesSampleAccumulator()
{
    stopAndDrop();
}

void TimeSeriesSampleAccumulator::initTableLayout(const ContextPtr & context)
{
    const auto settings = storage.getStorageSettings();
    auto tags_meta = storage.getTargetTable(ViewTarget::Tags, context)->getInMemoryMetadataPtr(context, false);
    id_type = tags_meta->columns.get(TimeSeriesColumnNames::ID).type;

    auto outer_meta = storage.getInMemoryMetadataPtr(context, false);
    const auto * samples_col_name = TimeSeriesColumnNames::getOuterSamples(storage.getVersion());
    std::tie(timestamp_type, value_type) = splitTimeSeriesType(outer_meta->columns.get(samples_col_name).type);
    timestamp_scale = tryGetDecimalScale(*timestamp_type).value_or(3);
    min_representable_time = timeSeriesMinRepresentableTime(timestamp_type);
    max_representable_time = timeSeriesMaxRepresentableTime(timestamp_type);

    const Int64 scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(timestamp_scale);
    end_inclusive_buckets = settings->hasEndInclusiveBuckets();
    samples_bucket_step = Decimal64(static_cast<Int64>((*settings)[TimeSeriesSetting::samples_bucket_step_seconds].value) * scale_multiplier);
    if (storage.hasTarget(ViewTarget::RecentSamples))
        recent_samples_bucket_step = Decimal64(static_cast<Int64>((*settings)[TimeSeriesSetting::recent_samples_bucket_step_seconds].value) * scale_multiplier);
    if (settings->hasBucketedTags())
        tags_bucket_step = Decimal64(static_cast<Int64>((*settings)[TimeSeriesSetting::tags_bucket_step_seconds].value) * scale_multiplier);

    has_histograms_column = settings->hasHistogramsInSamples();
    if (has_histograms_column)
    {
        histograms_array_type = TimeSeriesHistogramsColumns::makeHistogramsArrayType(timestamp_type);
        native_histogram_bucket_limit = (*settings)[TimeSeriesSetting::native_histogram_bucket_limit];
    }
}

Int64 TimeSeriesSampleAccumulator::computeTagsBucket(Int64 timestamp) const
{
    if (tags_bucket_step.value == 0)
        return 0;
    return getTimeSeriesBucket(
        Decimal64{timestamp}, tags_bucket_step, end_inclusive_buckets, min_representable_time, max_representable_time).value;
}

Int64 TimeSeriesSampleAccumulator::computeSamplesBucket(Int64 timestamp, Decimal64 step) const
{
    return getTimeSeriesBucket(
        Decimal64{timestamp}, step, end_inclusive_buckets, min_representable_time, max_representable_time).value;
}

bool TimeSeriesSampleAccumulator::isSeriesTagWrittenOrPending(const TimeSeriesSeriesID & id, Int64 timestamp)
{
    const Int64 bucket = computeTagsBucket(timestamp);
    if (auto cache = storage.getTagsDeduplicationCache())
    {
        const auto key_hash = TimeSeriesDeduplicationCache::hashDefaultSeriesKey(
            id.metric_name_hash,
            id.tags_hash,
            tags_bucket_step.value != 0 ? std::optional<Int64>{bucket} : std::nullopt);
        if (cache->containsUnexpired(key_hash))
            return true;
    }

    std::lock_guard lock{mutex};
    return active_buffer.tag_rows.contains(BucketKey{id, bucket});
}

void TimeSeriesSampleAccumulator::enqueueBatch(
    TimeSeriesAccumulatedBatch && batch,
    ContextPtr insert_context,
    CompletionCallback on_complete,
    bool flush_immediately)
{
    if (batch.empty())
    {
        if (on_complete)
            on_complete(nullptr);
        return;
    }

    PendingBuffer buffer_to_flush;
    bool should_flush_now = false;
    {
        std::lock_guard lock{mutex};
        if (stopped)
        {
            if (on_complete)
                on_complete(std::make_exception_ptr(Exception(ErrorCodes::QUERY_WAS_CANCELLED, "TimeSeriesSampleAccumulator is stopped")));
            return;
        }

        if (!active_buffer.flush_context)
            active_buffer.flush_context = std::move(insert_context);

        for (const auto & sample : batch.float_samples)
        {
            const Int64 bucket = computeSamplesBucket(sample.timestamp, samples_bucket_step);
            auto & entry = active_buffer.samples_by_bucket[BucketKey{sample.id, bucket}];
            entry.float_samples.emplace_back(sample.timestamp, sample.value);
            ++active_buffer.num_samples;
            active_buffer.approx_bytes += sizeof(std::pair<Int64, Float64>);
        }

        if (has_histograms_column)
        {
            for (auto & sample : batch.histogram_samples)
            {
                const Int64 bucket = computeSamplesBucket(sample.histogram.timestamp, samples_bucket_step);
                active_buffer.approx_bytes += estimateHistogramBytes(sample.histogram);
                auto & entry = active_buffer.samples_by_bucket[BucketKey{sample.id, bucket}];
                entry.histogram_samples.push_back(std::move(sample.histogram));
                ++active_buffer.num_samples;
            }
        }

        for (auto & tag_row : batch.tag_rows)
        {
            BucketKey key{tag_row.id, tag_row.tags_bucket};
            if (!active_buffer.tag_rows.contains(key))
            {
                active_buffer.approx_bytes += estimateTagRowBytes(tag_row);
                active_buffer.tag_rows.emplace(key, std::move(tag_row));
            }
        }

        for (auto & mf : batch.metric_families)
        {
            if (!mf.metric_family.empty() && !active_buffer.metric_families.contains(mf.metric_family))
            {
                active_buffer.approx_bytes += mf.metric_family.size() + mf.type.size() + mf.unit.size() + mf.help.size();
                String key = mf.metric_family;
                active_buffer.metric_families.emplace(std::move(key), std::move(mf));
            }
        }

        if (on_complete)
            active_buffer.callbacks.push_back(std::move(on_complete));

        should_flush_now = flush_immediately
            || active_buffer.num_samples >= config.max_buffered_samples
            || active_buffer.approx_bytes >= config.max_buffered_bytes;

        if (should_flush_now)
            buffer_to_flush = std::exchange(active_buffer, PendingBuffer{});
    }

    if (should_flush_now)
        flushPendingBuffer(std::move(buffer_to_flush));
    else
        cv.notify_one();
}

void TimeSeriesSampleAccumulator::flushNow()
{
    PendingBuffer buffer_to_flush;
    {
        std::lock_guard lock{mutex};
        if (active_buffer.empty())
            return;
        buffer_to_flush = std::exchange(active_buffer, PendingBuffer{});
    }
    flushPendingBuffer(std::move(buffer_to_flush));
}

void TimeSeriesSampleAccumulator::stopAndDrop()
{
    PendingBuffer leftover;
    {
        std::lock_guard lock{mutex};
        if (stopped)
            return;
        stopped = true;
        leftover = std::exchange(active_buffer, PendingBuffer{});
    }
    cv.notify_all();
    if (flush_thread && flush_thread->joinable())
        flush_thread->join();
    flush_thread.reset();

    if (!leftover.callbacks.empty())
    {
        auto err = std::make_exception_ptr(Exception(ErrorCodes::QUERY_WAS_CANCELLED, "TimeSeriesSampleAccumulator stopped"));
        for (const auto & cb : leftover.callbacks)
        {
            if (cb)
                cb(err);
        }
    }
}

void TimeSeriesSampleAccumulator::backgroundFlushLoop()
{
    DB::setThreadName(ThreadName::DEFAULT_THREAD_POOL);
    while (true)
    {
        PendingBuffer buffer_to_flush;
        {
            std::unique_lock lock{mutex};
            cv.wait(lock, [this] { return stopped || !active_buffer.empty() || flush_requested; });
            if (stopped)
                return;

            if (!flush_requested && config.flush_interval_ms > 0)
            {
                cv.wait_for(
                    lock,
                    std::chrono::milliseconds(config.flush_interval_ms),
                    [this]
                    {
                        return stopped || flush_requested
                            || active_buffer.num_samples >= config.max_buffered_samples
                            || active_buffer.approx_bytes >= config.max_buffered_bytes;
                    });
            }

            if (stopped)
                return;

            flush_requested = false;
            if (active_buffer.empty())
                continue;

            buffer_to_flush = std::exchange(active_buffer, PendingBuffer{});
        }
        flushPendingBuffer(std::move(buffer_to_flush));
    }
}

void TimeSeriesSampleAccumulator::pushInnerTableBlock(ViewTarget::Kind kind, Block block, const ContextPtr & context) const
{
    if (!block.rows())
        return;

    const auto target_table_id = storage.getTargetTableID(kind, context);
    auto insert_query = make_intrusive<ASTInsertQuery>();
    insert_query->table_id = target_table_id;

    auto columns_ast = make_intrusive<ASTExpressionList>();
    for (const auto & name : block.getNames())
        columns_ast->children.emplace_back(make_intrusive<ASTIdentifier>(name));
    insert_query->columns = columns_ast;

    auto insert_context = Context::createCopy(context);
    insert_context->setCurrentQueryId(fmt::format("{}:otap_acc:{}", context->getCurrentQueryId(), kind));
    if (!insert_context->getSettingsRef()[Setting::optimize_on_insert].changed)
        insert_context->setSetting("optimize_on_insert", Field(false));

    InterpreterInsertQuery interpreter(
        insert_query,
        insert_context,
        /* allow_materialized = */ true,
        /* no_squash = */ false,
        /* no_destination = */ false,
        /* async_insert = */ false);

    auto io = interpreter.execute();
    for (const auto & processor : io.pipeline.getProcessors())
    {
        if (auto * sink = dynamic_cast<SinkToStorage *>(processor.get()))
            sink->setCheckPreconditionsOnStart(true);
    }

    PushingPipelineExecutor executor(io.pipeline);
    executor.start();

    const Block & target_header = executor.getHeader();
    auto converting_dag = ActionsDAG::makeConvertingActions(
        block.getColumnsWithTypeAndName(),
        target_header.getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        insert_context);
    ExpressionActions converting_actions(std::move(converting_dag), ExpressionActionsSettings(insert_context));
    converting_actions.execute(block);

    executor.push(std::move(block));
    executor.finish();
}

Block TimeSeriesSampleAccumulator::buildTagsBlock(
    const UnorderedMapWithMemoryTracking<BucketKey, TimeSeriesTagRowEntry, BucketKeyHash> & tag_rows,
    const ContextPtr & context) const
{
    auto tags_meta = storage.getTargetTable(ViewTarget::Tags, context)->getInMemoryMetadataPtr(context, false);
    const auto settings = storage.getStorageSettings();
    const size_t num_rows = tag_rows.size();

    auto id_metric_col = ColumnUInt64::create();
    auto id_tags_col = ColumnUUID::create();
    id_metric_col->reserve(num_rows);
    id_tags_col->reserve(num_rows);

    auto metric_name_type = tags_meta->columns.get(TimeSeriesColumnNames::MetricName).type;
    auto metric_name_col = metric_name_type->createColumn();
    metric_name_col->reserve(num_rows);

    VectorWithMemoryTracking<std::tuple<String, MutableColumnPtr, DataTypePtr>> extra_columns;
    UnorderedMapWithMemoryTracking<std::string_view, IColumn *> extra_columns_by_tag;
    const Map & tags_to_columns = (*settings)[TimeSeriesSetting::tags_to_columns];
    extra_columns.reserve(tags_to_columns.size());
    for (const auto & entry : tags_to_columns)
    {
        const auto & tuple = entry.safeGet<Tuple>();
        const auto & tag_name = tuple.at(0).safeGet<String>();
        const auto & col_name = tuple.at(1).safeGet<String>();
        auto col_type = tags_meta->columns.get(col_name).type;
        auto col = col_type->createColumn();
        col->reserve(num_rows);
        extra_columns_by_tag[tag_name] = col.get();
        extra_columns.emplace_back(col_name, std::move(col), std::move(col_type));
    }

    auto tags_map_type = typeid_cast<boost::intrusive_ptr<const DataTypeMap>>(tags_meta->columns.get(TimeSeriesColumnNames::Tags).type);
    if (!tags_map_type)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have a Map type", TimeSeriesColumnNames::Tags);
    auto out_tags_keys = tags_map_type->getKeyType()->createColumn();
    auto out_tags_vals = tags_map_type->getValueType()->createColumn();
    auto out_tags_offsets = ColumnArray::ColumnOffsets::create();
    out_tags_offsets->reserve(num_rows);

    MutableColumnPtr bucket_col;
    if (tags_bucket_step.value != 0)
    {
        bucket_col = timestamp_type->createColumn();
        bucket_col->reserve(num_rows);
    }

    for (const auto & [bucket_key, row] : tag_rows)
    {
        id_metric_col->getData().push_back(row.id.metric_name_hash);
        id_tags_col->getData().push_back(row.id.tags_hash);
        metric_name_col->insertData(row.metric_name.data(), row.metric_name.size());

        for (const auto & [k, v] : row.sorted_tags)
        {
            if (auto it = extra_columns_by_tag.find(k); it != extra_columns_by_tag.end())
                it->second->insertData(v.data(), v.size());
            out_tags_keys->insertData(k.data(), k.size());
            out_tags_vals->insertData(v.data(), v.size());
        }
        out_tags_offsets->insert(out_tags_keys->size());

        const size_t expected_rows = out_tags_offsets->size();
        for (auto & extra : extra_columns)
        {
            auto & col = std::get<1>(extra);
            if (col->size() < expected_rows)
                col->insertDefault();
        }

        if (bucket_col)
            assert_cast<ColumnDecimal<DateTime64> &>(*bucket_col).getData().push_back(DateTime64{row.tags_bucket});
    }

    Columns id_tuple_cols;
    id_tuple_cols.push_back(std::move(id_metric_col));
    id_tuple_cols.push_back(std::move(id_tags_col));

    Columns tags_tuple_cols;
    tags_tuple_cols.push_back(std::move(out_tags_keys));
    tags_tuple_cols.push_back(std::move(out_tags_vals));

    Block block;
    block.insert(ColumnWithTypeAndName{ColumnTuple::create(std::move(id_tuple_cols)), id_type, TimeSeriesColumnNames::ID});
    block.insert(ColumnWithTypeAndName{std::move(metric_name_col), metric_name_type, TimeSeriesColumnNames::MetricName});
    for (auto & [col_name, col, col_type] : extra_columns)
        block.insert(ColumnWithTypeAndName{std::move(col), col_type, col_name});
    block.insert(ColumnWithTypeAndName{
        ColumnMap::create(ColumnArray::create(ColumnTuple::create(std::move(tags_tuple_cols)), std::move(out_tags_offsets))),
        tags_map_type,
        TimeSeriesColumnNames::Tags});
    if (bucket_col)
        block.insert(ColumnWithTypeAndName{std::move(bucket_col), timestamp_type, TimeSeriesColumnNames::Bucket});
    return block;
}

Block TimeSeriesSampleAccumulator::buildSamplesBlock(
    const UnorderedMapWithMemoryTracking<BucketKey, SeriesBucketData, BucketKeyHash> & samples_by_bucket,
    Decimal64 bucket_step) const
{
    UnorderedMapWithMemoryTracking<BucketKey, SeriesBucketData, BucketKeyHash> rebucketed;
    const auto * source_map = &samples_by_bucket;
    if (bucket_step != samples_bucket_step)
    {
        for (const auto & [key, data] : samples_by_bucket)
        {
            for (const auto & [ts, val] : data.float_samples)
            {
                const Int64 b = computeSamplesBucket(ts, bucket_step);
                rebucketed[BucketKey{key.id, b}].float_samples.emplace_back(ts, val);
            }
            for (const auto & hist : data.histogram_samples)
            {
                const Int64 b = computeSamplesBucket(hist.timestamp, bucket_step);
                rebucketed[BucketKey{key.id, b}].histogram_samples.push_back(hist);
            }
        }
        source_map = &rebucketed;
    }

    VectorWithMemoryTracking<const std::pair<const BucketKey, SeriesBucketData> *> sorted_entries;
    sorted_entries.reserve(source_map->size());
    for (const auto & kv : *source_map)
        sorted_entries.push_back(&kv);
    ::sort(sorted_entries.begin(), sorted_entries.end(), [](const auto * a, const auto * b) { return a->first < b->first; });

    const size_t num_rows = sorted_entries.size();
    auto out_id_metric = ColumnUInt64::create();
    auto out_id_tags = ColumnUUID::create();
    out_id_metric->reserve(num_rows);
    out_id_tags->reserve(num_rows);

    auto out_sample_ts = timestamp_type->createColumn();
    auto out_sample_val = ColumnFloat64::create();
    auto out_sample_offsets = ColumnArray::ColumnOffsets::create();
    out_sample_offsets->reserve(num_rows);

    auto out_bucket = timestamp_type->createColumn();
    auto out_min_time = timestamp_type->createColumn();
    auto out_max_time = timestamp_type->createColumn();
    out_bucket->reserve(num_rows);
    out_min_time->reserve(num_rows);
    out_max_time->reserve(num_rows);

    MutableColumnPtr hist_ts;
    std::optional<TimeSeriesHistogramsColumnsMutableView::Columns> hist_payload;
    std::optional<TimeSeriesHistogramsColumnsMutableView> hist_view;
    ColumnArray::ColumnOffsets::MutablePtr hist_offsets;
    if (has_histograms_column)
    {
        hist_ts = timestamp_type->createColumn();
        hist_payload.emplace(TimeSeriesHistogramsColumnsMutableView::createPayloadColumns());
        hist_view.emplace(*hist_ts, *hist_payload);
        hist_offsets = ColumnArray::ColumnOffsets::create();
        hist_offsets->reserve(num_rows);
    }

    auto & sample_ts_data = assert_cast<ColumnDecimal<DateTime64> &>(*out_sample_ts).getData();
    auto & sample_val_data = out_sample_val->getData();
    auto & bucket_data = assert_cast<ColumnDecimal<DateTime64> &>(*out_bucket).getData();
    auto & min_time_data = assert_cast<ColumnDecimal<DateTime64> &>(*out_min_time).getData();
    auto & max_time_data = assert_cast<ColumnDecimal<DateTime64> &>(*out_max_time).getData();

    VectorWithMemoryTracking<size_t> hist_series_offsets;
    VectorWithMemoryTracking<std::pair<Int64, Float64>> float_scratch;
    VectorWithMemoryTracking<const TimeSeriesHistogramSampleData *> hist_scratch;

    for (const auto * entry_ptr : sorted_entries)
    {
        const auto & [key, data] = *entry_ptr;
        if (data.float_samples.empty() && data.histogram_samples.empty())
            continue;

        std::optional<Int64> row_min;
        std::optional<Int64> row_max;
        auto update_min_max = [&](Int64 ts)
        {
            if (!row_min || ts < *row_min)
                row_min = ts;
            if (!row_max || ts > *row_max)
                row_max = ts;
        };

        float_scratch.assign(data.float_samples.begin(), data.float_samples.end());
        if (float_scratch.size() > 1)
        {
            std::stable_sort(float_scratch.begin(), float_scratch.end(), [](const auto & a, const auto & b) { return a.first < b.first; });
            size_t out_idx = 0;
            for (size_t i = 0; i < float_scratch.size(); ++i)
            {
                if (out_idx == 0 || float_scratch[i].first != float_scratch[out_idx - 1].first)
                    float_scratch[out_idx++] = float_scratch[i];
                else
                    float_scratch[out_idx - 1].second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(float_scratch[out_idx - 1].second, float_scratch[i].second);
            }
            float_scratch.resize(out_idx);
        }

        for (const auto & [ts, val] : float_scratch)
        {
            sample_ts_data.push_back(DateTime64{ts});
            sample_val_data.push_back(val);
            update_min_max(ts);
        }
        out_sample_offsets->getData().push_back(sample_ts_data.size());

        if (has_histograms_column)
        {
            hist_scratch.clear();
            hist_scratch.reserve(data.histogram_samples.size());
            for (const auto & h : data.histogram_samples)
                hist_scratch.push_back(&h);
            if (hist_scratch.size() > 1)
            {
                std::stable_sort(hist_scratch.begin(), hist_scratch.end(), [](const auto * a, const auto * b) { return a->timestamp < b->timestamp; });
                size_t out_idx = 0;
                for (size_t i = 0; i < hist_scratch.size(); ++i)
                {
                    if (out_idx == 0 || hist_scratch[i]->timestamp != hist_scratch[out_idx - 1]->timestamp)
                        hist_scratch[out_idx++] = hist_scratch[i];
                    else
                        hist_scratch[out_idx - 1] = hist_scratch[i];
                }
                hist_scratch.resize(out_idx);
            }

            auto & pos_int_tup = assert_cast<ColumnTuple &>(hist_view->positive_int.getData());
            auto & neg_int_tup = assert_cast<ColumnTuple &>(hist_view->negative_int.getData());
            auto & pos_flt_tup = assert_cast<ColumnTuple &>(hist_view->positive_float.getData());
            auto & neg_flt_tup = assert_cast<ColumnTuple &>(hist_view->negative_float.getData());

            auto & pos_int_idx = assert_cast<ColumnInt32 &>(pos_int_tup.getColumn(0)).getData();
            auto & pos_int_cnt = assert_cast<ColumnInt64 &>(pos_int_tup.getColumn(1)).getData();
            auto & neg_int_idx = assert_cast<ColumnInt32 &>(neg_int_tup.getColumn(0)).getData();
            auto & neg_int_cnt = assert_cast<ColumnInt64 &>(neg_int_tup.getColumn(1)).getData();
            auto & pos_flt_idx = assert_cast<ColumnInt32 &>(pos_flt_tup.getColumn(0)).getData();
            auto & pos_flt_cnt = assert_cast<ColumnFloat64 &>(pos_flt_tup.getColumn(1)).getData();
            auto & neg_flt_idx = assert_cast<ColumnInt32 &>(neg_flt_tup.getColumn(0)).getData();
            auto & neg_flt_cnt = assert_cast<ColumnFloat64 &>(neg_flt_tup.getColumn(1)).getData();
            auto & custom_vals = assert_cast<ColumnFloat64 &>(hist_view->custom_values.getData()).getData();

            for (const auto * h : hist_scratch)
            {
                appendHistogramSampleToColumns(
                    *h,
                    *hist_view,
                    pos_int_idx,
                    pos_int_cnt,
                    hist_view->positive_int.getOffsets(),
                    neg_int_idx,
                    neg_int_cnt,
                    hist_view->negative_int.getOffsets(),
                    pos_flt_idx,
                    pos_flt_cnt,
                    hist_view->positive_float.getOffsets(),
                    neg_flt_idx,
                    neg_flt_cnt,
                    hist_view->negative_float.getOffsets(),
                    custom_vals,
                    hist_view->custom_values.getOffsets());
                update_min_max(h->timestamp);
            }
            hist_offsets->getData().push_back(hist_view->size());
            hist_series_offsets.push_back(hist_view->size());
        }

        out_id_metric->getData().push_back(key.id.metric_name_hash);
        out_id_tags->getData().push_back(key.id.tags_hash);
        bucket_data.push_back(DateTime64{key.bucket});
        min_time_data.push_back(DateTime64{*row_min});
        max_time_data.push_back(DateTime64{*row_max});
    }

    Columns id_cols;
    id_cols.push_back(std::move(out_id_metric));
    id_cols.push_back(std::move(out_id_tags));

    Columns sample_tuple_cols;
    sample_tuple_cols.push_back(std::move(out_sample_ts));
    sample_tuple_cols.push_back(std::move(out_sample_val));

    Block block;
    block.insert(ColumnWithTypeAndName{ColumnTuple::create(std::move(id_cols)), id_type, TimeSeriesColumnNames::ID});
    block.insert(ColumnWithTypeAndName{
        ColumnArray::create(ColumnTuple::create(std::move(sample_tuple_cols)), std::move(out_sample_offsets)),
        makeSamplesArrayType(timestamp_type, value_type),
        TimeSeriesColumnNames::Samples});

    if (has_histograms_column)
    {
        MutableColumns hist_elements(TimeSeriesHistogramsColumns::getPayloadElements().size() + 1);
        hist_elements[TimeSeriesHistogramsColumns::getTimestampPosition()] = std::move(hist_ts);
        for (const auto col_enum : TimeSeriesHistogramsColumns::getPayloadElements())
            hist_elements[TimeSeriesHistogramsColumns::getTuplePosition(col_enum)] = std::move((*hist_payload)[static_cast<size_t>(col_enum)]);

        auto hist_tuple = ColumnTuple::create(std::move(hist_elements));
        if (!hist_tuple->empty())
        {
            detectTimeSeriesHistogramResets(*hist_tuple, hist_series_offsets);
            setFirstTimeSeriesHistogramHints(*hist_tuple, hist_offsets->getData());
        }
        auto hist_array = ColumnArray::create(std::move(hist_tuple), std::move(hist_offsets));
        if (!hist_array->empty())
            validateTimeSeriesHistograms(*hist_array, timestamp_type, native_histogram_bucket_limit);

        block.insert(ColumnWithTypeAndName{std::move(hist_array), histograms_array_type, TimeSeriesColumnNames::Histograms});
    }

    block.insert(ColumnWithTypeAndName{std::move(out_bucket), timestamp_type, TimeSeriesColumnNames::Bucket});
    block.insert(ColumnWithTypeAndName{std::move(out_min_time), timestamp_type, TimeSeriesColumnNames::MinTime});
    block.insert(ColumnWithTypeAndName{std::move(out_max_time), timestamp_type, TimeSeriesColumnNames::MaxTime});
    return block;
}

Block TimeSeriesSampleAccumulator::buildMetricFamiliesBlock(
    const UnorderedMapWithMemoryTracking<String, TimeSeriesMetricFamilyEntry> & metric_families) const
{
    auto mf_type = make_intrusive<DataTypeString>();
    auto mf_col = mf_type->createColumn();
    auto type_col = mf_type->createColumn();
    auto unit_col = mf_type->createColumn();
    auto help_col = mf_type->createColumn();
    mf_col->reserve(metric_families.size());
    type_col->reserve(metric_families.size());
    unit_col->reserve(metric_families.size());
    help_col->reserve(metric_families.size());

    for (const auto & [_, entry] : metric_families)
    {
        mf_col->insertData(entry.metric_family.data(), entry.metric_family.size());
        type_col->insertData(entry.type.data(), entry.type.size());
        unit_col->insertData(entry.unit.data(), entry.unit.size());
        help_col->insertData(entry.help.data(), entry.help.size());
    }

    Block block;
    block.insert(ColumnWithTypeAndName{std::move(mf_col), mf_type, TimeSeriesColumnNames::getInnerMetricFamily(storage.getVersion())});
    block.insert(ColumnWithTypeAndName{std::move(type_col), mf_type, TimeSeriesColumnNames::Type});
    block.insert(ColumnWithTypeAndName{std::move(unit_col), mf_type, TimeSeriesColumnNames::Unit});
    block.insert(ColumnWithTypeAndName{std::move(help_col), mf_type, TimeSeriesColumnNames::Help});
    return block;
}

void TimeSeriesSampleAccumulator::flushPendingBuffer(PendingBuffer && buffer)
{
    std::exception_ptr flush_error;
    try
    {
        ContextPtr context = buffer.flush_context ? buffer.flush_context : global_context;

        if (!buffer.tag_rows.empty())
        {
            Block tags_block = buildTagsBlock(buffer.tag_rows, context);
            TimeSeriesDeduplicationCache::PendingRows pending_tags;
            auto tags_cache = storage.getTagsDeduplicationCache();
            if (tags_cache)
            {
                const size_t id_pos = tags_block.getPositionByName(TimeSeriesColumnNames::ID);
                if (tags_bucket_step.value != 0)
                {
                    const size_t bucket_pos = tags_block.getPositionByName(TimeSeriesColumnNames::Bucket);
                    tags_block = tags_cache->filterOutWrittenRows(tags_block, std::pair{id_pos, bucket_pos}, pending_tags);
                }
                else
                {
                    tags_block = tags_cache->filterOutWrittenRows(tags_block, id_pos, pending_tags);
                }
            }
            if (tags_block.rows())
                pushInnerTableBlock(ViewTarget::Tags, std::move(tags_block), context);
            if (tags_cache && !pending_tags.empty())
                tags_cache->markRowsAsWritten(std::move(pending_tags));
        }

        if (!buffer.samples_by_bucket.empty())
        {
            Block samples_block = buildSamplesBlock(buffer.samples_by_bucket, samples_bucket_step);
            std::optional<Block> recent_samples_block;
            if (recent_samples_bucket_step)
            {
                if (*recent_samples_bucket_step == samples_bucket_step)
                    recent_samples_block = samples_block;
                else
                    recent_samples_block = buildSamplesBlock(buffer.samples_by_bucket, *recent_samples_bucket_step);
            }

            if (recent_samples_block && samples_block.rows() && recent_samples_block->rows())
            {
                getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
                ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::DEFAULT_THREAD_POOL);
                runner.enqueueAndKeepTrack([this, block = std::move(samples_block), context]() mutable
                {
                    pushInnerTableBlock(ViewTarget::Samples, std::move(block), context);
                });
                runner.enqueueAndKeepTrack([this, block = std::move(*recent_samples_block), context]() mutable
                {
                    pushInnerTableBlock(ViewTarget::RecentSamples, std::move(block), context);
                });
                runner.waitForAllToFinishAndRethrowFirstError();
            }
            else
            {
                if (samples_block.rows())
                    pushInnerTableBlock(ViewTarget::Samples, std::move(samples_block), context);
                if (recent_samples_block && recent_samples_block->rows())
                    pushInnerTableBlock(ViewTarget::RecentSamples, std::move(*recent_samples_block), context);
            }
        }

        if (!buffer.metric_families.empty())
        {
            Block mf_block = buildMetricFamiliesBlock(buffer.metric_families);
            TimeSeriesDeduplicationCache::PendingRows pending_mf;
            auto mf_cache = storage.getMetricFamiliesDeduplicationCache();
            if (mf_cache)
            {
                const size_t key_pos = mf_block.getPositionByName(TimeSeriesColumnNames::getInnerMetricFamily(storage.getVersion()));
                mf_block = mf_cache->filterOutWrittenRows(mf_block, key_pos, pending_mf);
            }
            if (mf_block.rows())
                pushInnerTableBlock(ViewTarget::MetricFamilies, std::move(mf_block), context);
            if (mf_cache && !pending_mf.empty())
                mf_cache->markRowsAsWritten(std::move(pending_mf));
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to flush accumulated TimeSeries batch");
        flush_error = std::current_exception();
    }

    for (const auto & cb : buffer.callbacks)
    {
        if (cb)
            cb(flush_error);
    }
}

}
