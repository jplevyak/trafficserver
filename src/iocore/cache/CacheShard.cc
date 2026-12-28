/** @file

  The part of the cache that some of the objects are in.

  @par License

  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
 */

#include "CacheShard.h"
#include "P_CacheInternal.h"

#include "tscore/InkErrno.h"

int
CacheShard::open_write(CacheVC *vc, int allow_if_writers, int max_writers)
{
  bool agg_error = false;
  if (!vc->f.remove) {
    agg_error = (!vc->f.update && fragments->is_behind());
#ifdef CACHE_AGG_FAIL_RATE
    agg_error = agg_error || ((uint32_t)this_ethread()->generator.random() < (uint32_t)(UINT_MAX * CACHE_AGG_FAIL_RATE));
#endif
  }

  if (agg_error) {
    ts::Metrics::Counter::increment(cache_rsb.write_backlog_failure);
    ts::Metrics::Counter::increment(cache_vol->vol_rsb.write_backlog_failure);

    return ECACHE_WRITE_FAIL;
  }

  if (open_dir.open_write(vc, allow_if_writers, max_writers)) {
    return 0;
  }
  return ECACHE_DOC_BUSY;
}

int
CacheShard::open_write_lock(CacheVC *vc, int allow_if_writers, int max_writers)
{
  OpenDir::Lock lock{open_dir, vc->first_key};
  return this->open_write(vc, allow_if_writers, max_writers);
}

int
CacheShard::close_write(CacheVC *vc)
{
  OpenDir::Lock lock{open_dir, vc->first_key};
  return open_dir.close_write(vc);
}
