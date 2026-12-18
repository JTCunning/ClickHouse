#pragma once

#include <Core/Block.h>
#include <Interpreters/Context_fwd.h>

#include <functional>


namespace DB
{
class StorageTimeSeries;

/// Inserts an outer block into `storage`, routing through `AsynchronousInsertQueue` when `async_insert` is enabled.
/// Calls `on_accepted` once the block is stored; for an async insert that is when its flush succeeds.
void insertTimeSeriesBlock(
    Block block,
    StorageTimeSeries & storage,
    const ContextMutablePtr & context,
    std::function<void()> on_accepted);

}
