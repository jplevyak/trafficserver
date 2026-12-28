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

#pragma once

#include "FragmentEngine.h"
#include "P_CacheDir.h"

#include <atomic>

struct CacheVC;
struct CacheVol;
class RamCache;

/** Has the objects whose keys lead to it, both those that are stored and those that are being written.

    This is all that a CacheVC knows of where its object is. What stores the fragments is behind the engine, which can be of any
    kind and is not owned by this. A volume has one or more of these.
 */
struct CacheShard {
  /** The caller has yet to set @c fragments, as an engine that moves them needs @c open_dir for its listener.

      @param[in] disk_path Of the disk, for those that ask where an object is. It is kept as long as this is.
      @param[in] fd Of the disk.
   */
  CacheShard(char const *disk_path, int fd) : disk_path(disk_path), fd(fd) {}

  /** Add a writer to an object. The caller has the OpenDir::Lock of that.

      @return 0, or else the error to tell the user.
   */
  int open_write(CacheVC *vc, int allow_if_writers, int max_writers);
  /// The same, but takes the OpenDir::Lock itself.
  int open_write_lock(CacheVC *vc, int allow_if_writers, int max_writers);
  /// Take a writer from its object. Takes the OpenDir::Lock itself.
  int close_write(CacheVC *vc);

  /// The caller has the OpenDir::Lock of the object, and the result is only good while it has that.
  OpenDirEntry *
  open_read(CryptoHash const &key) const
  {
    return open_dir.open_read(&key);
  }

  OpenDir         open_dir;            ///< The objects that are being written.
  FragmentEngine *fragments = nullptr; ///< Where they are stored.
  RamCache  *ram_cache = nullptr; ///< For @c fragments, which it may be used by. It is empty until it is known how large it is.
  CryptoHash hash_id;             ///< Decides which objects it has. It has to be the same after a restart.
  CacheVol  *cache_vol = nullptr; ///< What this is part of, for its statistics.
  std::atomic<bool> is_offline{false}; ///< Whether the volume goes on without this, as its engine has failed.
  char const       *disk_path;
  int               fd; ///< Only tells the disks apart, for the probes.
};
