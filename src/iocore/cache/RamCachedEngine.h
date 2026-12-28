/** @file

  A RAM cache in front of an engine that has none.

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

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>

struct CacheVol;
class RamCache;

/** Keeps what is read from another engine in a RAM cache, and has all else done by that engine.

    A RAM cache does not know what is current. So all changes have to be made by this, which makes it forget what they replace. A
    read that is under way during a change is not kept, as it can have what was there before.

    The other engine can lose a fragment that is still in the RAM cache. Then the first change that needs it is refused, and it is
    forgotten.

    The other engine must not move fragments or need holds, as it is not told of the reads that this answers. It may keep what is
    read and lose the rest, so of what is read often it gets a read now and then.
 */
class RamCachedEngine final : public FragmentEngine
{
public:
  /** The caller owns @a ram_cache, which can be empty at first.

      @param[in] engine What stores the fragments.
      @param[in] ram_cache Is only used by this.
      @param[in] cache_vol For its settings.
   */
  RamCachedEngine(std::unique_ptr<FragmentEngine> engine, RamCache *ram_cache, CacheVol const *cache_vol);

  bool          try_read(FragmentRead &read) override;
  bool          read(FragmentRead &read) override;
  void          cancel(FragmentRead &read) override;
  int64_t       capacity() const override;
  int64_t       bytes_used() const override;
  bool          has_failed() const override;
  void          close() override;
  FragmentSizes sizes() const override;
  bool          store(FragmentWrite &write) override;
  PublishStatus publish(CacheKey const &object_key, std::initializer_list<FragmentChange> changes) override;
  bool          is_behind() const override;
  void          remove(CacheKey const &key, FragmentRef ref) override;
  bool          may_have(CacheKey const &key) override;
  bool          next(FragmentScan &scan) override;
  void          cancel(FragmentScan &scan) override;
  void          keep(FragmentRef ref) override;
  void          release(FragmentRef ref) override;
  bool          is_locked_here() const override;

private:
  class Fill;
  struct Record;

  /// Tells a read whether any of some keys was changed meanwhile.
  struct alignas(64) Changes {
    std::mutex            mutex; ///< Is held to add to the RAM cache, or to change the count and forget.
    std::atomic<uint64_t> count{0};
  };

  static constexpr size_t N_CHANGES = 1024; ///< So that few reads are not kept because of a change to another key.

  Changes &_changes_of(CacheKey const &key);
  bool     _find(FragmentRead &read, bool will_retry);
  void     _keep(FragmentRead &read, uint64_t count, int64_t position);
  void     _forget(CacheKey const &key);
  void     _changed(CacheKey const &key);
  bool     _is_worth_keeping(FragmentRead const &read) const;

  std::unique_ptr<FragmentEngine> _engine;
  RamCache                       *_ram_cache;
  CacheVol const                 *_cache_vol;
  std::atomic<int64_t>            _position{0}; ///< How many bytes were stored since the start.
  std::array<Changes, N_CHANGES>  _changes;
};
