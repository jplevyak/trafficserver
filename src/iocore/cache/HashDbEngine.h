/** @file

  Stores fragments in a hashdb database.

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

#include <hashdb.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

/** Stores fragments in a hashdb database, which is a file or a device.

    The database knows only values and their keys. It writes a value and has it found in one step, can wait for the disk to find
    out what it has, and can do things in any order. So this has what was changed in memory until the database has it too, which
    makes a change visible at once. Only one thread at a time changes what the database has for a key.

    The database has a cache's idea of what to keep: what is read when it is old is written again, and the rest is lost. It asks
    about each value that it is about to lose, and those that are pinned are written again too. That is as well as can be done, so
    some are lost if they are more than about half of what there is room for, or if writes are faster than the disk can read. A
    write that is to be synced is flushed when the database gets it, but nobody waits for that.
 */
class HashDbEngine final : public FragmentEngine
{
public:
  struct Options {
    std::string path;             ///< Of a file, which is made if it is not there, or of a device.
    int64_t     size         = 0; ///< In bytes, which an existing database does not change.
    int         average_size = 0; ///< Of an object, for how large an index a new database gets.
    uint32_t    target_size  = 0; ///< Of a fragment, or 0 to use the setting for all.

    /** A file that is there from when the database fails until it was cleared.

        What was replaced or removed after a failure can still be in the database, so it is cleared when it is opened again. This
        is not kept in the database or next to it, as that may be a device, and is what has failed. If it is empty then nothing is
        noted.
     */
    std::string failure_path{};

    bool can_pin = false; ///< Whether pins count. If so then everything is read once more before it is lost.

    /// Is called once if it breaks after it was opened, by a thread of the database.
    std::function<void()> on_failure{};
  };

  /// This opens the database, which can take a while after a crash. If it cannot be opened then the engine has failed.
  explicit HashDbEngine(Options options);
  ~HashDbEngine() override;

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
  class Load;
  class Walk;
  struct Record;
  using Hits = std::vector<HashDB::Extent>;

  /// A fragment as the database has it. It is freed by threads that have no IOBuffer allocators.
  struct Value {
    std::unique_ptr<char[]> bytes;
    uint32_t                size      = 0;
    bool                    is_synced = false;

    Record const &record() const;
  };
  using ValuePtr = std::shared_ptr<Value const>;

  /// What was changed for a key and the database may not have yet.
  struct Change {
    ValuePtr              value;                  ///< What is found, if anything.
    bool                  is_all_removed = false; ///< Whether nothing that the database has counts. If not, @c removed is gone.
    std::vector<uint64_t> removed;
    uint64_t              version = 0; ///< Is new after each change.
    int64_t               pending = 0; ///< How much of @c _backlog this is.
  };

  /// What the database has for a key, for a writer that has to know.
  struct Lookup {
    bool     is_done  = false;
    bool     is_stale = false; ///< Whether the key was changed since this was started.
    uint64_t serial   = 0;     ///< Tells it from an earlier one that is still under way.
    ValuePtr value;
  };

  struct KeyHash {
    size_t
    operator()(CacheKey const &key) const
    {
      return key.fold();
    }
  };
  template <typename T> using ByKey = std::unordered_map<CacheKey, T, KeyHash>;

  enum class Known { YES, NO };

  /// The ones that need @c _mutex.
  /// @{
  Known    _find(CacheKey const &key, ValuePtr &value) const;
  Known    _find_for_writer(CacheKey const &key, ValuePtr &value) const;
  ValuePtr _stored_value(uint64_t id) const;
  bool     _change(CacheKey const &key, ValuePtr const &value, uint64_t old);
  void     _drop_lookup(CacheKey const &key);
  /// @}

  bool _answer(FragmentRead &read, ValuePtr const &value) const;
  void _finish(FragmentRead &read, int result, Hits const &hits, std::vector<uint64_t> const &removed) const;
  void _look_up(CacheKey const &key);
  void _end_lookup(CacheKey const &key, uint64_t serial, Hits const &hits);
  void _write_changes(CacheKey const &key);
  void _note_failure() const;
  void _start_writing(CacheKey const &key);
  void _free(Hits const &hits) const;
  bool _find_head(ValuePtr &value) const;

  static bool        _describe(char const *bytes, Fragment &fragment);
  static void const *_newest(Hits const &hits, CacheKey const &key, uint32_t &size);

  Options const             _options;
  std::unique_ptr<HashDB>   _db;
  mutable std::shared_mutex _open_mutex; ///< Is shared by those that ask the database for something.
  bool                      _is_open = false;
  std::atomic<bool>         _has_failed{false};
  std::atomic<int64_t>      _backlog{0}; ///< Bytes that the database has yet to take.
  std::atomic<int64_t>      _written{0}; ///< Bytes since this was opened.
  std::atomic<uint64_t>     _last_id;

  mutable std::mutex                                          _mutex;
  ByKey<Change>                                               _changes;
  ByKey<Lookup>                                               _lookups;
  std::list<CacheKey>                                         _lookup_order; ///< The oldest is first.
  uint64_t                                                    _last_lookup = 0;
  std::list<ValuePtr>                                         _stored; ///< To be published, or were of late. The oldest is first.
  std::unordered_map<uint64_t, std::list<ValuePtr>::iterator> _stored_by_id;
  int64_t                                                     _stored_bytes = 0;
};
