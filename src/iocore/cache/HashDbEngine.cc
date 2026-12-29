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

#include "HashDbEngine.h"
#include "P_CacheInternal.h"

#include "tscore/Diags.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <deque>
#include <filesystem>
#include <span>
#include <string>
#include <system_error>
#include <unordered_set>
#include <utility>

#include <fcntl.h>
#include <unistd.h>

namespace
{
DbgCtl dbg_ctl_cache_hashdb{"cache_hashdb"};

constexpr uint32_t RECORD_MAGIC     = 0x46524148;      ///< Has to change if the Record does.
constexpr uint32_t MAX_SIZE         = 2 * 1024 * 1024; ///< Of the data in a fragment.
constexpr uint64_t BUFFER_SIZE      = 4 * 1024 * 1024; ///< Of the database, which limits a fragment with its header.
constexpr int      N_THREADS        = 32;              ///< So this many reads at once.
constexpr int64_t  MAX_STORED_BYTES = 32 * 1024 * 1024;
constexpr size_t   MAX_LOOKUPS      = 1024;
constexpr int      MIN_INDEX_SHARE  = 512; ///< Is the least that a value takes in the database.

/// The database spreads keys by their lower bits, and compares the upper ones before it reads anything.
uint64_t
db_key(CacheKey const &key)
{
  return key.b[0];
}
} // end anonymous namespace

/// What is before the header and the data in the database.
struct HashDbEngine::Record {
  uint32_t magic;
  uint16_t major; ///< Of the version of the cache that wrote it.
  uint16_t minor;
  uint64_t id; ///< A newer fragment has a higher one, also after a restart.
  CacheKey object_key;
  CacheKey key;
  uint64_t object_size;
  uint32_t header_size;
  uint32_t data_size;
  uint32_t type;
  uint32_t has_alternates;
  int64_t  pinned_until; ///< In seconds since 1970, or 0.

  /// What the database returns need not be aligned.
  static Record
  copy_of(void const *bytes)
  {
    Record record;
    std::memcpy(static_cast<void *>(&record), bytes, sizeof(record));
    return record;
  }

  /// From the end of this.
  uint64_t
  data_offset() const
  {
    return INK_ALIGN(static_cast<uint64_t>(header_size), sizeof(uint64_t));
  }

  uint64_t
  size() const
  {
    return sizeof(Record) + this->data_offset() + data_size;
  }

  /// Whether a value that the database has is to be kept.
  static bool
  is_pinned(std::span<uint8_t const> value)
  {
    if (value.size() < sizeof(Record)) {
      return false;
    }
    Record const record = copy_of(value.data());
    return record.magic == RECORD_MAGIC && record.pinned_until > ink_get_hrtime() / HRTIME_SECOND;
  }
};

HashDbEngine::Record const &
HashDbEngine::Value::record() const
{
  return *reinterpret_cast<Record const *>(bytes.get());
}

/** Waits for the database on behalf of a reader.

    The database calls from a thread of its own, which can neither take the lock of the reader nor use its allocators. So this goes
    on from the event loop, also if the read was cancelled.
 */
class HashDbEngine::Load : public Continuation
{
public:
  Load(HashDbEngine const *engine, FragmentRead *read)
    : Continuation(read->reader->mutex.get()), _engine(engine), _read(read), _thread(this_ethread())
  {
    SET_HANDLER(&Load::done);
  }

  /// The caller has the lock of the reader.
  void
  cancel()
  {
    _read = nullptr;
  }

  void
  loaded(int result, Hits hits)
  {
    _result = result;
    _hits   = std::move(hits);
    _thread->schedule_imm(this);
  }

  int
  done(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    Continuation *reader = nullptr;
    if (_read) {
      reader         = _read->reader;
      _read->pending = nullptr;
      _engine->_finish(*_read, _result, _hits, removed);
    }
    _engine->_free(_hits);
    delete this;
    return reader ? reader->handleEvent(FRAGMENT_EVENT_READ, nullptr) : EVENT_DONE;
  }

  std::vector<uint64_t> removed; ///< What the database could still have when this was started, though it is gone.

private:
  HashDbEngine const *_engine;
  FragmentRead       *_read;
  EThread            *_thread;
  int                 _result = 0;
  Hits                _hits;
};

/** Goes over what the database has on behalf of a scan.

    The database reads a part at a time, which a thread of its own waits for. That thread has this to itself until it is done, and
    otherwise the lock of the reader is needed.
 */
class HashDbEngine::Walk : public Continuation
{
public:
  Walk(HashDbEngine *engine, FragmentScan *scan)
    : Continuation(scan->reader->mutex.get()), _engine(engine), _scan(scan), _thread(this_ethread())
  {
    SET_HANDLER(&Walk::_loaded);
    // The database may not have these changes yet. It can have them by the time that what was read before is looked at, and then
    // nothing else tells that this is out of date.
    std::lock_guard lock{engine->_mutex};
    for (auto const &[key, change] : engine->_changes) {
      if (_is_head(change.value.get(), key)) {
        heads.push_back(change.value);
      }
      if (change.value || change.is_all_removed) {
        _early.insert(key);
      }
      _removed.insert(change.removed.begin(), change.removed.end());
    }
  }

  /// Have the next heads read. @return @c false if there are no more.
  bool
  load()
  {
    std::shared_lock open{_engine->_open_mutex};
    if (_is_over || !_engine->_is_open) {
      return false;
    }
    _is_loading = true;
    _engine->_db->thread_pool_->add_job(
      [](void *data) -> void * {
        auto *walk = static_cast<Walk *>(data);
        walk->_load();
        walk->_thread->schedule_imm(walk);
        return nullptr;
      },
      this);
    return true;
  }

  void
  cancel()
  {
    _scan = nullptr;
    if (!_is_loading) {
      delete this;
    }
  }

  std::deque<ValuePtr> heads; ///< That were read and the scan has yet to come to.

private:
  static bool
  _is_head(Value const *value, CacheKey const &key)
  {
    return value && value->record().has_alternates && value->record().header_size && value->record().object_key == key;
  }

  void
  _load()
  {
    std::shared_lock open{_engine->_open_mutex}; // The database cannot be closed during this.
    if (_engine->_is_open && !_values) {
      _values = _engine->_db->start_scan();
    }
    Hits      hits;
    int const result = _engine->_is_open && _values ? _engine->_db->scan(*_values, hits) : -1;
    if (result < 0 && _engine->_is_open) {
      Warning("a scan of the hashdb database %s ended early, as that cannot be read", _engine->_options.path.c_str());
    }
    _is_over = result != 0;
    for (HashDB::Extent const &hit : hits) {
      if (hit.len < sizeof(Record)) {
        continue;
      }
      Record const          record = Record::copy_of(hit.data);
      std::vector<uint64_t> keys;
      if (record.magic != RECORD_MAGIC || record.size() != hit.len || !record.has_alternates || !record.header_size ||
          _early.contains(record.object_key) || _removed.contains(record.id) || _engine->_db->get_keys(hit.data, keys) != 0 ||
          std::ranges::find(keys, db_key(record.object_key)) == keys.end()) {
        continue;
      }
      auto value  = std::make_shared<Value>();
      value->size = hit.len;
      value->bytes.reset(new char[hit.len]);
      std::memcpy(value->bytes.get(), hit.data, hit.len);
      heads.push_back(std::move(value));
    }
    _engine->_free(hits);
  }

  int
  _loaded(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    _is_loading = false;
    if (!_scan) {
      delete this;
      return EVENT_DONE;
    }
    Continuation *reader = _scan->reader;
    return _engine->next(*_scan) ? reader->handleEvent(FRAGMENT_EVENT_READ, nullptr) : EVENT_DONE; // This can be deleted by now.
  }

  HashDbEngine                         *_engine;
  FragmentScan                         *_scan;
  EThread                              *_thread;
  std::shared_ptr<HashDB::Scan>         _values;
  std::unordered_set<CacheKey, KeyHash> _early;   ///< For which nothing that the database has counts.
  std::unordered_set<uint64_t>          _removed; ///< What the database could still have when this was started, though it is gone.
  bool                                  _is_loading = false;
  bool                                  _is_over    = false;
};

HashDbEngine::HashDbEngine(Options options)
  : _options(std::move(options)), _db(HashDB::create()), _last_id(static_cast<uint64_t>(ink_get_hrtime()))
{
  // The database ends the process if it cannot open the path.
  int const fd = ::open(_options.path.c_str(), O_RDWR | O_CREAT, 0600);
  if (fd < 0) {
    Error("cannot open the hashdb database %s: %s", _options.path.c_str(), strerror(errno));
    _has_failed = true;
    return;
  }
  ::close(fd);

  _db->retention_           = HashDB::Retention::Cache;
  _db->write_buffer_size_   = BUFFER_SIZE;
  _db->concurrency_         = N_THREADS;
  _db->io_uring_threads_    = 0; // That is for many reads at once.
  _db->init_data_per_index_ = std::max(_options.average_size / 3, MIN_INDEX_SHARE);
  if (_options.can_pin) {
    _db->keep_ = Record::is_pinned;
  }
  std::error_code error;
  bool const has_old_objects = !_options.failure_path.empty() && (std::filesystem::exists(_options.failure_path, error) || error);
  if (has_old_objects) {
    Warning("the hashdb database %s failed when it was last used, so it is cleared", _options.path.c_str());
  }
  if (_db->slice(_options.path.c_str(), _options.size) != 0 || (has_old_objects && _db->reinitialize() != 0) || _db->open() != 0) {
    Error("cannot open the hashdb database %s", _options.path.c_str());
    _has_failed = true;
    return;
  }
  if (has_old_objects && !std::filesystem::remove(_options.failure_path, error) && error) {
    Warning("cannot remove %s, so the hashdb database is cleared again at the next start: %s", _options.failure_path.c_str(),
            error.message().c_str());
  }
  _is_open = true;
}

HashDbEngine::~HashDbEngine()
{
  this->close();
}

void
HashDbEngine::close()
{
  std::unique_lock open{_open_mutex};
  if (std::exchange(_is_open, false)) {
    open.unlock();
    // The threads of the database still do what they were asked to.
    if (_db->close() != 0) {
      Error("the hashdb database %s could not save everything", _options.path.c_str());
      this->_note_failure();
    }
  }
}

bool
HashDbEngine::try_read(FragmentRead &read)
{
  ValuePtr value;
  {
    std::lock_guard lock{_mutex};
    if (this->_find(read.key, value) == Known::NO) {
      return false;
    }
  }
  return this->_answer(read, value);
}

bool
HashDbEngine::read(FragmentRead &read)
{
  ValuePtr              value;
  std::vector<uint64_t> removed;
  {
    std::unique_lock lock{_mutex};
    if (this->_find(read.key, value) == Known::YES) {
      lock.unlock();
      return this->_answer(read, value);
    }
    if (auto const spot = _changes.find(read.key); spot != _changes.end()) {
      removed = spot->second.removed;
    }
  }
  std::shared_lock open{_open_mutex};
  if (!_is_open) {
    read.status = FragmentStatus::ABSENT;
    return true;
  }
  auto *load    = new Load(this, &read);
  load->removed = std::move(removed);
  read.pending  = load;
  read.status   = FragmentStatus::WAITING;
  if (_db->read(db_key(read.key), [load](int result, Hits hits) { load->loaded(result, std::move(hits)); }, true) == 0) {
    return false;
  }
  delete load;
  read.pending = nullptr;
  this->_finish(read, 1, {}, {});
  return true;
}

void
HashDbEngine::cancel(FragmentRead &read)
{
  if (read.pending) {
    static_cast<Load *>(std::exchange(read.pending, nullptr))->cancel();
  }
  read.status = FragmentStatus::NONE;
}

int64_t
HashDbEngine::capacity() const
{
  return _options.size;
}

int64_t
HashDbEngine::bytes_used() const
{
  // The database does not say what it had when it was opened.
  return std::min(_written.load(), _options.size);
}

bool
HashDbEngine::has_failed() const
{
  return _has_failed;
}

FragmentSizes
HashDbEngine::sizes() const
{
  uint32_t const target = _options.target_size ? _options.target_size : static_cast<uint32_t>(cache_config_target_fragment_size);
  return {.target = std::min(target, MAX_SIZE), .max = MAX_SIZE};
}

bool
HashDbEngine::store(FragmentWrite &write)
{
  write.status = StoreStatus::FAILED;
  Record record;
  record.magic          = RECORD_MAGIC;
  record.major          = CACHE_DB_MAJOR_VERSION;
  record.minor          = CACHE_DB_MINOR_VERSION;
  record.id             = ++_last_id;
  record.object_key     = write.object_key;
  record.key            = write.key;
  record.object_size    = write.object_size;
  record.header_size    = write.header_size;
  record.data_size      = write.data_size;
  record.type           = write.type;
  record.has_alternates = write.alternates != nullptr;
  record.pinned_until   = write.pin_time ? ink_get_hrtime() / HRTIME_SECOND + write.pin_time : 0;
  // The database adds something to each value, which is less than its smallest block.
  if (_has_failed || record.size() + STORE_BLOCK_SIZE > BUFFER_SIZE) {
    return true;
  }

  auto value       = std::make_shared<Value>();
  value->size      = static_cast<uint32_t>(record.size());
  value->is_synced = write.is_synced;
  value->bytes.reset(new char[value->size]);
  char *header = value->bytes.get() + sizeof(Record);
  std::memcpy(value->bytes.get(), &record, sizeof(record));
  write.copy_header(header);
  std::memset(header + record.header_size, 0, record.data_offset() - record.header_size);
  write.copy_data(header + record.data_offset());

  std::lock_guard lock{_mutex};
  _stored_by_id[record.id]  = _stored.insert(_stored.end(), value);
  _stored_bytes            += value->size;
  // Writers that gave up do not say so.
  while (_stored_bytes > MAX_STORED_BYTES) {
    _stored_bytes -= _stored.front()->size;
    _stored_by_id.erase(_stored.front()->record().id);
    _stored.pop_front();
  }
  write.ref = {
    .words = {record.id, 0}
  };
  write.status = StoreStatus::STORED;
  return true;
}

PublishStatus
HashDbEngine::publish(CacheKey const & /* object_key ATS_UNUSED */, std::initializer_list<FragmentChange> changes)
{
  std::vector<CacheKey> to_write;
  {
    std::unique_lock lock{_mutex};
    CacheKey const  &first_key = changes.begin()->key;
    ValuePtr         first_value;
    // This is what a head is before it is published by another key, if that was not stored of late.
    bool needs_first = changes.begin()->needs_old;
    for (FragmentChange const &change : changes) {
      ink_assert(!change.needs_old || &change == changes.begin());
      needs_first = needs_first || (change.ref && !this->_stored_value(change.ref.words[0]));
    }
    if (needs_first) {
      if (this->_find_for_writer(first_key, first_value) == Known::NO) {
        lock.unlock();
        this->_look_up(first_key);
        return PublishStatus::BUSY;
      }
      uint64_t const id = first_value ? first_value->record().id : 0;
      if (changes.begin()->needs_old && id != changes.begin()->old.words[0]) {
        return PublishStatus::REFUSED;
      }
    }
    for (FragmentChange const &change : changes) {
      if (!change.ref && !change.old) {
        continue;
      }
      ValuePtr value;
      if (change.ref) {
        value = this->_stored_value(change.ref.words[0]);
        if (!value && first_value && first_value->record().id == change.ref.words[0]) {
          value = first_value;
        }
        if (!value && !change.old) {
          continue; // It is lost already.
        }
      }
      if (this->_change(change.key, value, change.ref ? 0 : change.old.words[0])) {
        to_write.push_back(change.key);
      }
    }
  }
  for (CacheKey const &key : to_write) {
    this->_start_writing(key);
  }
  return PublishStatus::DONE;
}

bool
HashDbEngine::is_behind() const
{
  return _backlog > cache_config_agg_write_backlog;
}

void
HashDbEngine::remove(CacheKey const &key, FragmentRef ref)
{
  this->publish(key, {
                       {.key = key, .old = ref}
  });
}

bool
HashDbEngine::may_have(CacheKey const &key)
{
  std::lock_guard lock{_mutex};
  ValuePtr        value;
  return this->_find(key, value) == Known::NO || value;
}

bool
HashDbEngine::next(FragmentScan &scan)
{
  auto *walk = static_cast<Walk *>(scan.pending);
  if (!walk) {
    scan.pending = walk = new Walk(this, &scan);
  }
  while (!walk->heads.empty() && !_has_failed) {
    ValuePtr value = std::move(walk->heads.front());
    walk->heads.pop_front();
    if (this->_find_head(value) && _describe(value->bytes.get(), scan.found)) {
      Record const &record = value->record();
      scan.status          = FragmentStatus::FOUND;
      scan.key             = record.object_key;
      scan.ref             = {
                    .words = {record.id, 0}
      };
      return true;
    }
  }
  scan.found.clear();
  scan.ref = {};
  if (!_has_failed && walk->load()) {
    scan.status = FragmentStatus::WAITING;
    return false;
  }
  walk->cancel();
  scan.pending = nullptr;
  scan.status  = FragmentStatus::ABSENT;
  return true;
}

void
HashDbEngine::cancel(FragmentScan &scan)
{
  if (scan.pending) {
    static_cast<Walk *>(std::exchange(scan.pending, nullptr))->cancel();
  }
  scan.status = FragmentStatus::NONE;
}

void
HashDbEngine::keep(FragmentRef /* ref ATS_UNUSED */)
{
  // The database does so by itself.
}

void
HashDbEngine::release(FragmentRef /* ref ATS_UNUSED */)
{
}

bool
HashDbEngine::is_locked_here() const
{
  return false;
}

/** Look only at what was changed.

    @param[in] key Of the fragment.
    @param[out] value What is found, if that is known. Otherwise the database has to be asked.
 */
HashDbEngine::Known
HashDbEngine::_find(CacheKey const &key, ValuePtr &value) const
{
  auto const spot = _changes.find(key);
  if (spot == _changes.end() || (!spot->second.value && !spot->second.is_all_removed)) {
    return Known::NO;
  }
  value = spot->second.value;
  return Known::YES;
}

/// As _find(), but with what a lookup has found.
HashDbEngine::Known
HashDbEngine::_find_for_writer(CacheKey const &key, ValuePtr &value) const
{
  if (this->_find(key, value) == Known::YES) {
    return Known::YES;
  }
  auto const lookup = _lookups.find(key);
  if (lookup == _lookups.end() || !lookup->second.is_done) {
    return Known::NO;
  }
  value = lookup->second.value;
  if (auto const spot = _changes.find(key); value && spot != _changes.end()) {
    auto const &removed = spot->second.removed;
    if (std::find(removed.begin(), removed.end(), value->record().id) != removed.end()) {
      value = nullptr;
    }
  }
  return Known::YES;
}

/** Find out what has become of a head that the database had.

    @param[in,out] value The head, which is replaced by a newer one.
    @return Whether there still is one.
 */
bool
HashDbEngine::_find_head(ValuePtr &value) const
{
  std::lock_guard lock{_mutex};
  Record const   &record = value->record();
  auto const      spot   = _changes.find(record.object_key);
  if (spot == _changes.end()) {
    return true;
  }
  Change const &change = spot->second;
  if (change.value) {
    value = change.value;
    return value->record().has_alternates && value->record().header_size;
  }
  return !change.is_all_removed && std::ranges::find(change.removed, record.id) == change.removed.end();
}

HashDbEngine::ValuePtr
HashDbEngine::_stored_value(uint64_t id) const
{
  auto const spot = _stored_by_id.find(id);
  return spot == _stored_by_id.end() ? nullptr : *spot->second;
}

/** Have something else found by a key.

    @param[in] key Of the fragment.
    @param[in] value What is found from now on, if anything.
    @param[in] old Without a value, the only one that is removed. Otherwise 0, and anything is replaced.
    @return Whether the caller has to have the change written.
 */
bool
HashDbEngine::_change(CacheKey const &key, ValuePtr const &value, uint64_t old)
{
  auto const [spot, is_new] = _changes.try_emplace(key);
  Change &change            = spot->second;
  if (value || !old) {
    change.value          = value;
    change.is_all_removed = true;
  } else if (change.value && change.value->record().id == old) {
    change.value = nullptr; // What was there before that is gone too.
  } else if (!change.is_all_removed) {
    change.removed.push_back(old);
  } else {
    return false; // There is something else.
  }
  int64_t const pending  = value ? value->size : 0;
  _backlog              += pending - change.pending;
  change.pending         = pending;
  ++change.version;
  this->_drop_lookup(key);
  return is_new;
}

/// What was looked up for a key is out of date, and also what is still under way could be.
void
HashDbEngine::_drop_lookup(CacheKey const &key)
{
  auto const lookup = _lookups.find(key);
  if (lookup == _lookups.end()) {
    return;
  }
  if (lookup->second.is_done) {
    _lookups.erase(lookup);
    std::erase(_lookup_order, key);
  } else {
    lookup->second.is_stale = true;
  }
}

/// Answer a read with a value, or with nothing. @return @c true, as it is done.
bool
HashDbEngine::_answer(FragmentRead &read, ValuePtr const &value) const
{
  read.status = FragmentStatus::ABSENT;
  if (value) {
    read.status = _describe(value->bytes.get(), read.found) ? FragmentStatus::FOUND : FragmentStatus::FAILED;
    read.ref    = {
         .words = {value->record().id, 0}
    };
  }
  read.is_from_memory = true;
  return true;
}

/// Answer a read with what the database found, unless that has changed meanwhile.
void
HashDbEngine::_finish(FragmentRead &read, int result, Hits const &hits, std::vector<uint64_t> const &removed) const
{
  uint32_t    size  = 0;
  auto const *bytes = static_cast<char const *>(_newest(hits, read.key, size));
  uint64_t    id    = 0;
  if (bytes) {
    Record const record = Record::copy_of(bytes);
    id                  = record.id;
  }
  ValuePtr value;
  {
    std::unique_lock lock{_mutex};
    if (this->_find(read.key, value) == Known::YES) {
      lock.unlock();
      this->_answer(read, value);
      return;
    }
  }
  read.is_from_memory = false;
  // What is removed after this was started can still be found, and after a failure also what was not changed because of that.
  if (_has_failed || std::find(removed.begin(), removed.end(), id) != removed.end()) {
    bytes = nullptr;
  }
  if (bytes) {
    read.status = _describe(bytes, read.found) ? FragmentStatus::FOUND : FragmentStatus::FAILED;
    read.ref    = {
         .words = {id, 0}
    };
  } else {
    read.status           = result < 0 ? FragmentStatus::FAILED : FragmentStatus::ABSENT;
    read.had_other_object = !hits.empty();
  }
}

/// Find out what the database has for a key, so that a writer that asks again can be told.
void
HashDbEngine::_look_up(CacheKey const &key)
{
  uint64_t serial;
  {
    std::lock_guard lock{_mutex};
    auto const [spot, is_new] = _lookups.try_emplace(key);
    if (!is_new) {
      return; // It is under way.
    }
    serial = spot->second.serial = ++_last_lookup;
    _lookup_order.push_back(key);
    // Writers that were told may have done without, and those that were not ask again.
    while (_lookup_order.size() > MAX_LOOKUPS) {
      _lookups.erase(_lookup_order.front());
      _lookup_order.pop_front();
    }
  }
  std::shared_lock open{_open_mutex};
  if (!_is_open || _db->read(
                     db_key(key),
                     [this, key, serial](int /* result ATS_UNUSED */, Hits const &hits) {
                       this->_end_lookup(key, serial, hits);
                       this->_free(hits);
                     },
                     true) != 0) {
    this->_end_lookup(key, serial, {});
  }
}

void
HashDbEngine::_end_lookup(CacheKey const &key, uint64_t serial, Hits const &hits)
{
  uint32_t               size = 0;
  std::shared_ptr<Value> value;
  if (void const *bytes = _newest(hits, key, size); bytes) {
    value       = std::make_shared<Value>();
    value->size = size;
    value->bytes.reset(new char[size]);
    std::memcpy(value->bytes.get(), bytes, size);
  }
  std::lock_guard lock{_mutex};
  auto const      spot = _lookups.find(key);
  if (spot == _lookups.end() || spot->second.serial != serial) {
    return;
  }
  if (spot->second.is_stale) {
    _lookups.erase(spot);
    std::erase(_lookup_order, key);
    return;
  }
  spot->second.value   = std::move(value);
  spot->second.is_done = true;
}

/// Have the database do what was changed for a key, and what is changed until that is done. No other thread does so meanwhile.
void
HashDbEngine::_write_changes(CacheKey const &key)
{
  while (true) {
    Change change;
    {
      std::lock_guard lock{_mutex};
      change = _changes.at(key);
    }
    uint64_t const at = db_key(key);
    int            result;
    if (change.value) {
      auto const mode  = change.value->is_synced ? HashDB::SyncMode::Flush : HashDB::SyncMode::Async;
      result           = _db->replace(at, change.value->bytes.get(), static_cast<int>(change.value->size), mode);
      _written        += change.value->size;
    } else {
      Hits hits;
      result = std::min(_db->read(at, hits), 0);
      for (HashDB::Extent const &hit : hits) {
        uint32_t    size  = 0;
        void const *bytes = _newest({hit}, key, size);
        if (!bytes) {
          continue;
        }
        Record const record = Record::copy_of(bytes);
        if (change.is_all_removed || std::find(change.removed.begin(), change.removed.end(), record.id) != change.removed.end()) {
          result = std::min(_db->remove(hit.data), result);
        }
      }
      this->_free(hits);
    }
    // It has to be opened again after a write failed.
    if (result < 0 && !_has_failed.exchange(true)) {
      Error("writing to the hashdb database %s failed", _options.path.c_str());
      this->_note_failure();
      if (_options.on_failure) {
        _options.on_failure();
      }
    }

    std::lock_guard lock{_mutex};
    auto const      spot = _changes.find(key);
    if (spot->second.version == change.version) {
      _backlog -= spot->second.pending;
      _changes.erase(spot);
      // From before this was written, and without the change there is nothing to correct it by.
      this->_drop_lookup(key);
      return;
    }
  }
}

/// Have the database cleared when it is opened again, even if that is after a crash of the machine.
void
HashDbEngine::_note_failure() const
{
  if (_options.failure_path.empty()) {
    return;
  }
  std::filesystem::path const path{_options.failure_path};
  std::error_code             error;
  std::filesystem::create_directories(path.parent_path(), error); // If that fails then so does the next.
  std::string const text = _options.path + "\n";
  int const         fd   = ::open(path.c_str(), O_WRONLY | O_CREAT, 0644);
  // That it is there is enough, whatever is in it.
  if (fd < 0 || ::write(fd, text.data(), text.size()) < 0 || ::fsync(fd) != 0) {
    Error("cannot write %s: %s. %s has to be deleted or cleared before the next start, as it can have old objects", path.c_str(),
          strerror(errno), _options.path.c_str());
  }
  if (fd >= 0) {
    ::close(fd);
  }
}

/// Have a thread of the database call _write_changes(). Once it is closed what was changed is only found here.
void
HashDbEngine::_start_writing(CacheKey const &key)
{
  struct Job {
    HashDbEngine *engine;
    CacheKey      key;
  };
  std::shared_lock open{_open_mutex};
  if (_is_open) {
    _db->thread_pool_->add_job(
      [](void *data) -> void * {
        std::unique_ptr<Job> job{static_cast<Job *>(data)};
        job->engine->_write_changes(job->key);
        return nullptr;
      },
      new Job{this, key});
  }
}

void
HashDbEngine::_free(Hits const &hits) const
{
  for (HashDB::Extent const &hit : hits) {
    if (hit.data) {
      _db->free_chunk(hit.data);
    }
  }
}

/** Make a fragment of a value.

    @param[in] bytes A whole value, which is copied, as the alternates are changed when they are decoded.
    @param[out] fragment What the value is.
    @return @c false if it is corrupt.
 */
bool
HashDbEngine::_describe(char const *bytes, Fragment &fragment)
{
  Record const record  = Record::copy_of(bytes);
  fragment.object_key  = record.object_key;
  fragment.key         = record.key;
  fragment.type        = static_cast<CacheFragType>(record.type);
  fragment.object_size = record.object_size;
  fragment.header_size = record.header_size;
  fragment.data_offset = static_cast<uint32_t>(record.data_offset());
  fragment.data_size   = record.data_size;
  int64_t const size   = record.size() - sizeof(Record);
  fragment.block       = new_IOBufferData(BUFFER_SIZE_INDEX_FOR_XMALLOC_SIZE(std::max<int64_t>(size, 1)));
  std::memcpy(fragment.block->data(), bytes + sizeof(Record), size);
  return !record.has_alternates || fragment.decode_alternates(ts::VersionNumber(record.major, record.minor));
}

/** Get the last value that was written for a key.

    @param[in] hits Can have others, as the database has only half of each key, and has those that are not removed yet.
    @param[in] key What it has to be for.
    @param[out] size Of the value.
 */
void const *
HashDbEngine::_newest(Hits const &hits, CacheKey const &key, uint32_t &size)
{
  void const *newest = nullptr;
  uint64_t    id     = 0;
  for (HashDB::Extent const &hit : hits) {
    if (!hit.data || hit.len < sizeof(Record)) {
      continue;
    }
    Record const record = Record::copy_of(hit.data);
    if (record.magic == RECORD_MAGIC && record.size() == hit.len && (record.object_key == key || record.key == key) &&
        record.id > id) {
      newest = hit.data;
      id     = record.id;
      size   = hit.len;
    }
  }
  return newest;
}
