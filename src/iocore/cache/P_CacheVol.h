/** @file

  A volume of the cache.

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

#pragma once

#include "P_CacheStats.h"

#include "iocore/cache/CacheDefs.h"

#include "tscore/List.h"

#include <cstdint>
#include <string>
#include <sys/types.h>

struct CacheShard;
struct DiskStripe;

/// What stores the objects of a volume.
enum class EngineType {
  STRIPE, ///< Disks, which are divided into stripes.
  MEMORY,
  HASHDB, ///< A database in a file or a device.
};

struct CacheVol {
  int          vol_number    = -1;
  CacheType    scheme        = CacheType::NONE;
  off_t        size          = 0;
  int          num_vols      = 0;
  int          avg_obj_size  = -1; // Defer to the records.config if not overriden
  int          fragment_size = -1; // Defer to the records.config if not overriden
  EngineType   engine        = EngineType::STRIPE;
  std::string  path; ///< For @c EngineType::HASHDB.
  bool         ramcache_enabled = true;
  int64_t      ram_cache_size   = -1;      // Per-volume RAM cache size (-1 = use shared allocation)
  int64_t      ram_cache_cutoff = -1;      // Per-volume RAM cache cutoff (-1 = use global cutoff)
  CacheShard **shards           = nullptr; ///< What it is made of, of which there are @c num_vols.
  DiskStripe **disk_stripes     = nullptr;
  LINK(CacheVol, link);
  // per volume stats
  CacheStatsBlock vol_rsb;

  CacheVol() {}
};
