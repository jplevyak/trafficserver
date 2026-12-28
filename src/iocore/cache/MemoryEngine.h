/** @file

  Stores fragments in memory only.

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

#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <unordered_map>
#include <vector>

/** Stores fragments in memory, up to a number of bytes, and loses those that were not used for longest.

    It is empty after a restart, so a fragment that is to survive a crash is stored as any other.

    All of it is done at once, so readers and writers are never called. Fragments are shared with readers, who can go on with one
    that is lost meanwhile.
 */
class MemoryEngine final : public FragmentEngine
{
public:
  /// @param[in] capacity In bytes.
  explicit MemoryEngine(int64_t capacity) : _capacity(capacity) {}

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

  /// The target for a volume that has its own, or 0 to use the setting for all.
  uint32_t target_size = 0;

private:
  struct Entry {
    uint64_t              id = 0; ///< Is not used again, so a ref to what is gone finds nothing.
    Fragment              fragment;
    int64_t               size = 0;
    std::vector<CacheKey> keys;             ///< What it is published by.
    ink_hrtime            pinned_until = 0; ///< Or 0 if it can be lost at any time.
  };
  using Entries = std::list<Entry>;
  struct KeyHash {
    size_t
    operator()(CacheKey const &key) const
    {
      return key.fold();
    }
  };

  /// All of these need the lock. What they take out goes to @a gone, to be freed without it.
  /// @{
  bool _make_room(int64_t size, Entries &gone);
  void _drop(Entries::iterator entry, Entries &gone);
  void _unpublish(CacheKey const &key);
  void _unpin_expired();
  void _touch(Entries::iterator entry);
  /// Keep the fragments that follow @a key as long as the one it has, so that a body is lost as a whole.
  void _touch_rest(CacheKey const &key);
  /// @}

  int64_t const                                            _capacity;
  mutable std::mutex                                       _mutex;
  int64_t                                                  _used    = 0;
  uint64_t                                                 _last_id = 0;
  Entries                                                  _entries;  ///< The one that was used last is first.
  Entries                                                  _pinned;   ///< Those that cannot be lost yet.
  std::multimap<ink_hrtime, uint64_t>                      _pin_ends; ///< Of what is in @c _pinned, though some can be gone.
  std::unordered_map<uint64_t, Entries::iterator>          _by_id;
  std::unordered_map<CacheKey, Entries::iterator, KeyHash> _by_key;
};
