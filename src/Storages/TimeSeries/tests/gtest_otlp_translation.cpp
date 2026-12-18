#include <Storages/TimeSeries/OTLPMetricsTranslation.h>

#include <Common/Exception.h>

#include <gtest/gtest.h>

#include <limits>

using namespace DB;

TEST(OTLPMetricsTranslation, MetricNameWithSuffixes)
{
    OTLPTranslationSettings settings;
    settings.translation_strategy = OTLPTranslationStrategy::UnderscoreEscapingWithSuffixes;

    EXPECT_EQ(
        translateOTLPMetricName("example.request.latency", "ms", OTLPMetricKind::Gauge, settings),
        "example_request_latency_milliseconds");
    EXPECT_EQ(
        translateOTLPMetricName("http.server.request.duration", "s", OTLPMetricKind::Histogram, settings),
        "http_server_request_duration_seconds");
    EXPECT_EQ(
        translateOTLPMetricName("requests.count", "1", OTLPMetricKind::MonotonicCounter, settings),
        "requests_count_total");
    EXPECT_EQ(
        translateOTLPMetricName("cpu.utilization", "1", OTLPMetricKind::Gauge, settings),
        "cpu_utilization_ratio");
    EXPECT_EQ(
        translateOTLPMetricName("network.io", "By/s", OTLPMetricKind::MonotonicCounter, settings),
        "network_io_bytes_per_second_total");
    EXPECT_EQ(
        translateOTLPMetricName("system.memory.usage", "By", OTLPMetricKind::Gauge, settings),
        "system_memory_usage_bytes");
    EXPECT_EQ(
        translateOTLPMetricName("requests.total", "{requests}", OTLPMetricKind::MonotonicCounter, settings),
        "requests_total");
    EXPECT_EQ(
        translateOTLPMetricName("1st.metric", "", OTLPMetricKind::Gauge, settings),
        "_1st_metric");
}

TEST(OTLPMetricsTranslation, MetricNameWithoutSuffixes)
{
    OTLPTranslationSettings settings;
    settings.translation_strategy = OTLPTranslationStrategy::UnderscoreEscapingWithoutSuffixes;

    EXPECT_EQ(
        translateOTLPMetricName("http.server.request.duration", "s", OTLPMetricKind::Histogram, settings),
        "http_server_request_duration");
    EXPECT_EQ(
        translateOTLPMetricName("requests.count", "1", OTLPMetricKind::MonotonicCounter, settings),
        "requests_count");
    EXPECT_EQ(
        translateOTLPMetricName("foo__bar.baz", "", OTLPMetricKind::Gauge, settings),
        "foo__bar_baz");
}

TEST(OTLPMetricsTranslation, MetricNameUTF8Strategies)
{
    OTLPTranslationSettings with_suffixes;
    with_suffixes.translation_strategy = OTLPTranslationStrategy::NoUTF8EscapingWithSuffixes;
    EXPECT_EQ(
        translateOTLPMetricName("http.server.duration", "s", OTLPMetricKind::Histogram, with_suffixes),
        "http.server.duration_seconds");
    EXPECT_EQ(
        translateOTLPMetricName("http.requests", "1", OTLPMetricKind::MonotonicCounter, with_suffixes),
        "http.requests_total");
    EXPECT_EQ(
        translateOTLPMetricName("cpu.usage", "1", OTLPMetricKind::Gauge, with_suffixes),
        "cpu.usage_ratio");

    OTLPTranslationSettings no_translation;
    no_translation.translation_strategy = OTLPTranslationStrategy::NoTranslation;
    EXPECT_EQ(
        translateOTLPMetricName("http.server.duration", "s", OTLPMetricKind::Histogram, no_translation),
        "http.server.duration");
}

TEST(OTLPMetricsTranslation, LabelNames)
{
    OTLPTranslationSettings settings;
    settings.translation_strategy = OTLPTranslationStrategy::UnderscoreEscapingWithSuffixes;

    EXPECT_EQ(translateOTLPLabelName("http.method", settings), "http_method");
    EXPECT_EQ(translateOTLPLabelName("123invalid", settings), "key_123invalid");
    EXPECT_EQ(translateOTLPLabelName("_private", settings), "key_private");
    EXPECT_EQ(translateOTLPLabelName("__reserved__", settings), "__reserved__");
    EXPECT_EQ(translateOTLPLabelName("a..b", settings), "a__b");

    settings.label_name_preserve_multiple_underscores = false;
    EXPECT_EQ(translateOTLPLabelName("a..b", settings), "a_b");

    settings.translation_strategy = OTLPTranslationStrategy::NoTranslation;
    EXPECT_EQ(translateOTLPLabelName("http.request.method", settings), "http.request.method");

    EXPECT_THROW(translateOTLPLabelName("", settings), Exception);
    EXPECT_THROW(translateOTLPLabelName("___", settings), Exception);
}

TEST(OTLPMetricsTranslation, UnitTranslation)
{
    EXPECT_EQ(translateOTLPUnit("s", false), "seconds");
    EXPECT_EQ(translateOTLPUnit("By/s", false), "bytes_per_second");
    EXPECT_EQ(translateOTLPUnit("1", false), "");
    EXPECT_EQ(translateOTLPUnit("{requests}", false), "");
    EXPECT_EQ(translateOTLPUnit("%", false), "percent");
}

TEST(OTLPMetricsTranslation, AlreadyValidLabelFastPath)
{
    const std::string_view samples[] = {
        "",
        "_",
        "___",
        "job",
        "cluster_name",
        "a__b",
        "__reserved__",
        "__a__b__",
        "_private",
        "123invalid",
        "http.method",
        "foo-bar",
        "café",
    };

    for (auto strategy : {
             OTLPTranslationStrategy::UnderscoreEscapingWithSuffixes,
             OTLPTranslationStrategy::UnderscoreEscapingWithoutSuffixes,
             OTLPTranslationStrategy::NoUTF8EscapingWithSuffixes,
             OTLPTranslationStrategy::NoTranslation})
    {
        for (bool underscore_sanitization : {true, false})
        {
            for (bool preserve_multi : {true, false})
            {
                OTLPTranslationSettings settings;
                settings.translation_strategy = strategy;
                settings.label_name_underscore_sanitization = underscore_sanitization;
                settings.label_name_preserve_multiple_underscores = preserve_multi;

                for (std::string_view s : samples)
                {
                    if (isAlreadyValidOTLPLabelName(s, settings))
                        EXPECT_EQ(translateOTLPLabelName(s, settings), s);
                }
            }
        }
    }
}

TEST(OTLPMetricsTranslation, FormatFloatLabelValue)
{
    char buf[64];
    EXPECT_EQ(formatPrometheusFloatToBuffer(0.0, buf, sizeof(buf)), "0");
    EXPECT_EQ(formatPrometheusFloatToBuffer(0.25, buf, sizeof(buf)), "0.25");
    EXPECT_EQ(formatPrometheusFloatToBuffer(std::numeric_limits<Float64>::infinity(), buf, sizeof(buf)), "+Inf");

    EXPECT_EQ(formatPrometheusFloatLabelValue(0.0), "0");
    EXPECT_EQ(formatPrometheusFloatLabelValue(-0.0), "0");
    EXPECT_EQ(formatPrometheusFloatLabelValue(0.5), "0.5");
    EXPECT_EQ(formatPrometheusFloatLabelValue(1.0), "1");
    EXPECT_EQ(formatPrometheusFloatLabelValue(0.005), "0.005");
    EXPECT_EQ(formatPrometheusFloatLabelValue(std::numeric_limits<Float64>::infinity()), "+Inf");
    EXPECT_EQ(formatPrometheusFloatLabelValue(-std::numeric_limits<Float64>::infinity()), "-Inf");
    EXPECT_EQ(formatPrometheusFloatLabelValue(std::numeric_limits<Float64>::quiet_NaN()), "NaN");
}
