/** @file

  The fragments that are stored in a stripe.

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

#include "StripeEngine.h"
#include "P_CacheDoc.h"
#include "P_CacheInternal.h"
#include "P_RamCache.h"
#include "StripeSM.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <utility>
#include <vector>

#define STORE_COLLISION 1

extern int64_t cache_config_ram_cache_cutoff;

namespace
{
DbgCtl dbg_ctl_cache_read{"cache_read"};
DbgCtl dbg_ctl_cache_ram{"cache_ram"};
DbgCtl dbg_ctl_cache_disk_error{"cache_disk_error"};
DbgCtl dbg_ctl_cache_bc{"cache_bc"};

// Removing a corrupt entry does not remove the copy of it that evacuation is making, so a search could find that forever.
constexpr int MAX_RESTARTS = 10;

// Test hook: when the env variable ATS_TEST_FORCE_CORRUPT_DOC is set at startup every EARLIEST fragment is treated as corrupt.
#if TS_HAS_TESTS
bool const test_force_corrupt_doc = std::getenv("ATS_TEST_FORCE_CORRUPT_DOC") != nullptr;
#else
constexpr bool test_force_corrupt_doc = false;
#endif

void
count_hit(ts::Metrics::Counter::AtomicType *all, ts::Metrics::Counter::AtomicType *vol)
{
  ts::Metrics::Counter::increment(all);
  ts::Metrics::Counter::increment(vol);
}

uint32_t
sum_of(Doc *doc)
{
  uint32_t checksum = 0;
  for (char *b = doc->hdr(); b < reinterpret_cast<char *>(doc) + doc->len; b++) {
    checksum += *b;
  }
  return checksum;
}

/** Decode the alternates of a document from a compressed RAM cache, which has them as they are on disk.

    @return @c false if the document is corrupt.
 */
bool
decode_ram_copy(Doc *doc, Ptr<IOBufferData> &buf)
{
  return (!cache_config_enable_checksum || doc->checksum == DOC_NO_CHECKSUM || sum_of(doc) == doc->checksum) &&
         Doc::decode_alternates(buf);
}
} // namespace

void
digest_fragment(StripeSM *stripe, Dir const &dir, CacheKey const &key, size_t nbytes, Ptr<IOBufferData> &buf, uint64_t object_size,
                bool is_from_memory, bool is_for_client)
{
  Doc *doc = reinterpret_cast<Doc *>(buf->data());
  ink_assert(stripe->mutex->nthread_holding < 1000);
  ink_assert(doc->magic == DOC_MAGIC);

  if (ts::VersionNumber(doc->v_major, doc->v_minor) > CACHE_DB_VERSION) {
    // future version, count as corrupted
    doc->magic = DOC_CORRUPT;
    Dbg(dbg_ctl_cache_bc, "Object is future version %d:%d - disk %s - doc id = %" PRIx64 ":%" PRIx64 "", doc->v_major, doc->v_minor,
        stripe->hash_text.get(), key.slice64(0), key.slice64(1));
    return;
  }

  // Everything below trusts len and hlen, and STORE_COLLISION lets a doc that is not ours get this far.
  if (doc->magic == DOC_MAGIC && (doc->len < sizeof(Doc) || doc->len > nbytes || doc->hlen > doc->len - sizeof(Doc))) {
    // Callers check the key before trusting len, so a doc that is not ours stays a collision and they keep probing.
    // Marking it corrupt would fail a read whose own fragment may be further down the chain.
    if (doc->first_key == key || doc->key == key) {
      Warning("Doc length %u (hlen %u) does not fit the %zu bytes read - disk %s offset %" PRIu64, doc->len, doc->hlen, nbytes,
              stripe->hash_text.get(), static_cast<uint64_t>(stripe->vol_offset(&dir)));
      doc->magic = DOC_CORRUPT;
    }
    return;
  }

  if (dbg_ctl_cache_read.on()) {
    char xt[CRYPTO_HEX_SIZE];
    Dbg(dbg_ctl_cache_read,
        "Read complete on fragment %s. Length: data payload=%d this fragment=%d total doc=%" PRId64 " prefix=%d",
        doc->key.toHexStr(xt), doc->data_len(), doc->len, doc->total_len, doc->prefix_len());
  }

  // put into ram cache?
  if (((doc->first_key == key) || (doc->key == key) || STORE_COLLISION) && doc->magic == DOC_MAGIC) {
    int okay = 1;
    if (cache_config_enable_checksum && doc->checksum != DOC_NO_CHECKSUM) {
      // verify that the checksum matches
      uint32_t checksum = sum_of(doc);
      ink_assert(checksum == doc->checksum);
      if (checksum != doc->checksum) {
        Note("cache: checksum error for [%" PRIu64 " %" PRIu64 "] len %d, hlen %d, disk %s, offset %" PRIu64 " size %zu",
             doc->first_key.b[0], doc->first_key.b[1], doc->len, doc->hlen, stripe->disk->path,
             static_cast<uint64_t>(stripe->vol_offset(&dir)), nbytes);
        doc->magic = DOC_CORRUPT;
        okay       = 0;
      }
    }
    bool copy_hdr = false;
    copy_hdr      = cache_config_ram_cache_compress && !is_from_memory && has_alternates(doc->doc_type) && doc->hlen;
    // If the doc has alternates we need to unmarshal the headers before putting in the ram cache
    // unless it could be compressed
    if (!copy_hdr && has_alternates(doc->doc_type) && doc->hlen && okay) {
      okay = Doc::decode_alternates(buf);
    }
    // Put the request in the ram cache only if its a open_read or lookup
    if (is_for_client && okay) {
      bool cutoff_check;
      // Determine effective cutoff: use per-volume override if set, otherwise use global
      int64_t effective_cutoff =
        (stripe->cache_vol->ram_cache_cutoff > 0) ? stripe->cache_vol->ram_cache_cutoff : cache_config_ram_cache_cutoff;
      // cutoff_check :
      // object_size == 0 for the first fragment (it is set from the vector)
      //                The decision on the first fragment is based on
      //                doc->total_len
      // After that, the decision is based of object_size (object_size != 0)
      // (effective_cutoff == 0) : no cutoffs
      cutoff_check = ((!object_size && static_cast<int64_t>(doc->total_len) < effective_cutoff) ||
                      (object_size && static_cast<int64_t>(object_size) < effective_cutoff) || !effective_cutoff);
      if (cutoff_check && !is_from_memory) {
        uint64_t o       = dir_offset(&dir);
        CacheKey ram_key = key;
        stripe->shard.ram_cache->put(&ram_key, buf.get(), doc->len, copy_hdr, o);
      }
      if (!object_size) {
        // keep a pointer to it. In case the state machine decides to
        // update this document, we don't have to read it back in memory
        // again
        stripe->first_fragment_key    = key;
        stripe->first_fragment_offset = dir_offset(&dir);
        stripe->first_fragment_data   = buf;
      }
    }
    // If it could be compressed, unmarshal after
    if (copy_hdr && has_alternates(doc->doc_type) && doc->hlen && okay) {
      okay = Doc::decode_alternates(buf);
    }
    if (!okay) {
      doc->magic = DOC_CORRUPT;
    }
  }
}

/// A search that has to wait, for the stripe lock or the disk.
class StripeEngine::Load final : public Continuation
{
public:
  Load(StripeEngine *engine, FragmentRead *read, Search &&search)
    : Continuation(read->reader->mutex.get()), _engine(engine), _read(read), _search(std::move(search))
  {
    SET_HANDLER(&Load::handle);
  }

  /// Wait for what @a step says is needed.
  void
  wait(Step step)
  {
    if (step == Step::STRIPE_BUSY) {
      _trigger = this_ethread()->schedule_in_local(this, HRTIME_MSECONDS(cache_config_mutex_retry_delay));
      return;
    }
    StripeSM *stripe     = _engine->_stripe;
    EThread  *thread     = this_ethread();
    _io.aiocb.aio_fildes = stripe->fd;
    _io.aiocb.aio_offset = stripe->vol_offset(&_search.dir);
    _io.aiocb.aio_nbytes = dir_approx_size(&_search.dir);
    if (static_cast<off_t>(_io.aiocb.aio_offset + _io.aiocb.aio_nbytes) > static_cast<off_t>(stripe->skip + stripe->len)) {
      _io.aiocb.aio_nbytes = stripe->skip + stripe->len - _io.aiocb.aio_offset;
    }
    _search.nbytes    = _io.aiocb.aio_nbytes;
    _search.buf       = new_IOBufferData(iobuffer_size_to_index(_io.aiocb.aio_nbytes, MAX_BUFFER_SIZE_INDEX), MEMALIGNED);
    _io.aiocb.aio_buf = _search.buf->data();
    _io.action        = this;
    _io.thread        = thread->tt == DEDICATED ? AIO_CALLBACK_THREAD_ANY : thread;
    _is_reading       = true;

    int const res = ink_aio_read(&_io);
    ink_assert(res >= 0);
    count_hit(cache_rsb.pread_count, stripe->cache_vol->vol_rsb.pread_count);
  }

  /// The reader is gone.
  void
  cancel()
  {
    _read = nullptr;
    if (!_is_reading) {
      _trigger->cancel_action();
      delete this;
    } // The disk still writes to the buffer.
  }

private:
  int
  handle(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    _trigger = nullptr;
    if (!_read) {
      delete this;
      return EVENT_DONE;
    }
    if (std::exchange(_is_reading, false)) {
      StripeSM *stripe = _engine->_stripe;
      if (DISK_BAD(stripe->disk)) {
        _io.aio_result = -1;
        Error("Canceling cache read: disk %s is bad.", stripe->hash_text.get());
      }
      if (!_io.ok()) {
        Dbg(dbg_ctl_cache_disk_error, "Read error on disk %s, %zu bytes at %" PRId64, stripe->hash_text.get(), _io.aiocb.aio_nbytes,
            static_cast<int64_t>(_io.aiocb.aio_offset));
        _read->status = FragmentStatus::FAILED;
        return this->_done();
      }
      _search.next = Search::Next::LOADED;
    } else if (_search.next == Search::Next::FIND && !_search.last_collision && _engine->try_read(*_read)) {
      return this->_done();
    }
    Step const step = _engine->_advance(*_read, _search);
    if (step != Step::DONE) {
      this->wait(step);
      return EVENT_CONT;
    }
    return this->_done();
  }

  int
  _done()
  {
    Continuation *reader = _read->reader;
    _read->pending       = nullptr;
    delete this;
    return reader->handleEvent(FRAGMENT_EVENT_READ, nullptr);
  }

  StripeEngine *_engine;
  FragmentRead *_read; ///< @c nullptr once cancelled.
  Search        _search;
  AIOCallback   _io;
  Event        *_trigger    = nullptr;
  bool          _is_reading = false;
};

FragmentRef
StripeEngine::ref_to(Dir const &dir)
{
  // Each hit does this, and to copy the words into memory and load them from there as one stalls the CPU.
  // What is left out is dir_next(), which is about the place of the entry in the directory.
  return {
    .words = {uint64_t{dir.w[0]} | uint64_t{dir.w[1]} << 16 | uint64_t{dir.w[2]} << 32, dir.w[4]}
  };
}

void
StripeEngine::tell_moved(CacheKey const &key, Dir const &from, Dir const &to)
{
  if (_listener) {
    _listener->head_moved(key, ref_to(from), ref_to(to));
  }
}

Dir
StripeEngine::entry_of(FragmentRef ref)
{
  Dir dir;
  dir.w[0] = static_cast<uint16_t>(ref.words[0]);
  dir.w[1] = static_cast<uint16_t>(ref.words[0] >> 16);
  dir.w[2] = static_cast<uint16_t>(ref.words[0] >> 32);
  dir.w[3] = 0;
  dir.w[4] = static_cast<uint16_t>(ref.words[1]);
  return dir;
}

/** Whether a document is the one that was asked for. If not then @a search is left where to go on from.

    The document is often not in the CPU cache, so call this without the stripe lock.
 */
bool
StripeEngine::_is_right(FragmentRead const &read, Search &search) const
{
  Doc const *doc = reinterpret_cast<Doc const *>(search.buf->data());

  if (doc->magic != DOC_MAGIC || (test_force_corrupt_doc && read.kind == FragmentKind::EARLIEST)) {
    static constexpr char const *NAMES[] = {"Head", "Earliest", "Middle"};
    char                         text[CRYPTO_HEX_SIZE];
    if (read.kind != FragmentKind::BODY && is_action_tag_set("cache")) {
      ink_release_assert(false);
    }
    Warning("%s: Doc %s does not match for %s", NAMES[static_cast<int>(read.kind)],
            doc->magic == DOC_CORRUPT ? "checksum" : "magic", read.key.toHexStr(text));
    search.next = Search::Next::CORRUPT;
    return false;
  }
  search.next = Search::Next::FIND;
  return (read.kind == FragmentKind::HEAD ? doc->first_key : doc->key) == read.key;
}

bool
StripeEngine::try_read(FragmentRead &read)
{
  Search         search;
  Presence const presence = _stripe->find_entry(&read.key, &search.dir);
  if (presence == Presence::UNKNOWN) {
    // Most often there is only a stale entry, which the lock can tell. If it is busy then read() counts that and waits.
    STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
    if (read.kind != FragmentKind::EARLIEST && lock.is_locked() &&
        !_stripe->directory.probe(&read.key, _stripe, &search.dir, &search.last_collision)) {
      read.status = FragmentStatus::ABSENT;
      return true;
    }
    return false;
  }
  if (presence == Presence::ABSENT) {
    // Evacuation can have one that is not in the directory yet.
    if (read.kind == FragmentKind::EARLIEST) {
      return false;
    }
    read.status = FragmentStatus::ABSENT;
    return true;
  }
  // A hold needs the lock.
  if (read.kind == FragmentKind::EARLIEST || !_stripe->shard.ram_cache) {
    return false;
  }

  int const state = _stripe->shard.ram_cache->get(&read.key, &search.buf, static_cast<uint64_t>(dir_offset(&search.dir)), true);
  if (state < RAM_HIT_COMPRESS_NONE) {
    return false;
  }
  // With compression the RAM cache keeps the headers as they are on disk, and this has its own copy of them to decode.
  Doc *doc = reinterpret_cast<Doc *>(search.buf->data());
  if (cache_config_ram_cache_compress && has_alternates(doc->doc_type) && doc->hlen && !decode_ram_copy(doc, search.buf)) {
    doc->magic = DOC_CORRUPT;
  }
  if (!this->_is_right(read, search)) {
    return false;
  }
  read.is_from_memory = true;
  read.was_compressed = state > RAM_HIT_COMPRESS_NONE;
  read.is_expiring =
    _stripe->within_hit_evacuate_window(&search.dir, _stripe->start + _stripe->published_position().block() * CACHE_BLOCK_SIZE);
  read.ref = ref_to(search.dir);
  Doc::describe(std::move(search.buf), read.found);
  read.status = FragmentStatus::FOUND;
  return true;
}

/// Whether what was loaded can be used. The caller has the stripe lock.
bool
StripeEngine::_can_check(FragmentRead const &read, Search &search) const
{
  if (read.kind == FragmentKind::BODY) {
    if (search.last_collision && _stripe->dir_valid(&search.dir)) {
      return true;
    }
    if (search.last_collision && dir_offset(&search.dir) != dir_offset(search.last_collision)) {
      search.last_collision = nullptr; // It has been or is being overwritten.
    }
    return false;
  }
  // For a client it needs to be outside the aggregation window to be evacuated as it is read. A writer replaces it, and must
  // not lose the alternates that are in it.
  if (read.is_for_client ? _stripe->dir_agg_valid(&search.dir) : _stripe->dir_valid(&search.dir)) {
    return true;
  }
  // An entry which is no longer valid may have been overwritten.
  if (!_stripe->dir_valid(&search.dir)) {
    search.last_collision = nullptr;
  }
  return false;
}

/// Look for the document of @c search.dir everywhere but on disk. The caller has the stripe lock.
bool
StripeEngine::_load_from_memory(FragmentRead &read, Search &search)
{
  CacheVol     *vol    = _stripe->cache_vol;
  int64_t const offset = dir_offset(&search.dir);
  size_t const  nbytes = dir_approx_size(&search.dir);

  int const state     = _stripe->shard.ram_cache->get(&read.key, &search.buf, static_cast<uint64_t>(offset));
  read.was_compressed = state > RAM_HIT_COMPRESS_NONE;
  if (state >= RAM_HIT_COMPRESS_NONE) {
    Dbg(dbg_ctl_cache_ram, "RAM cache hit");
    Doc const *doc = reinterpret_cast<Doc const *>(search.buf->data());
    if (!cache_config_ram_cache_compress || !has_alternates(doc->doc_type) || !doc->hlen) {
      return true;
    }
  } else if (read.key == _stripe->first_fragment_key && offset == _stripe->first_fragment_offset) {
    Dbg(dbg_ctl_cache_ram, "last open read hit");
    search.buf = _stripe->first_fragment_data;
    count_hit(cache_rsb.last_open_read_hits, vol->vol_rsb.last_open_read_hits);
    return true;
  } else if (_stripe->dir_agg_buf_valid(&search.dir)) {
    Dbg(dbg_ctl_cache_ram, "aggregation buffer hit");
    search.buf                            = new_IOBufferData(iobuffer_size_to_index(nbytes, MAX_BUFFER_SIZE_INDEX), MEMALIGNED);
    [[maybe_unused]] bool const is_copied = _stripe->copy_from_aggregate_write_buffer(search.buf->data(), search.dir, nbytes);
    ink_assert(is_copied);
    count_hit(cache_rsb.agg_buffer_hits, vol->vol_rsb.agg_buffer_hits);
  } else {
    Dbg(dbg_ctl_cache_ram, "all memory cache miss");
    count_hit(cache_rsb.all_mem_misses, vol->vol_rsb.all_mem_misses);
    return false;
  }
  digest_fragment(_stripe, search.dir, read.key, nbytes, search.buf, read.object_size, true, read.is_for_client);
  return true;
}

StripeEngine::Step
StripeEngine::_advance(FragmentRead &read, Search &search)
{
  using Next = Search::Next;

  while (true) {
    {
      STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
      if (!lock.is_locked()) {
        count_stripe_lock_contention(_stripe->cache_vol);
        return Step::STRIPE_BUSY;
      }

      if (search.next == Next::LOADED) {
        read.is_from_memory = false;
        if (_stripe->dir_valid(&search.dir)) {
          digest_fragment(_stripe, search.dir, read.key, search.nbytes, search.buf, read.object_size, false, read.is_for_client);
        }
        search.next = Next::CHECK;
      } else if (search.next == Next::CORRUPT) {
        if (read.kind == FragmentKind::BODY || ++search.restarts > MAX_RESTARTS) {
          read.status = FragmentStatus::FAILED;
          return Step::DONE;
        }
        // The entry may not be for this key, as directory entries can collide. So look at them all again.
        _stripe->directory.remove(&read.key, _stripe, &search.dir);
        search.last_collision = nullptr;
        search.next           = Next::FIND;
      }

      if (search.next == Next::FIND || !this->_can_check(read, search)) {
        read.had_other_object = search.buf != nullptr;
        search.next           = Next::FIND;
        if (!_stripe->directory.probe(&read.key, _stripe, &search.dir, &search.last_collision) &&
            !(read.kind == FragmentKind::EARLIEST && dir_lookaside_probe(&read.key, _stripe, &search.dir, nullptr))) {
          read.status = FragmentStatus::ABSENT;
          return Step::DONE;
        }
        if (!this->_load_from_memory(read, search)) {
          return Step::NEEDS_DISK;
        }
        read.is_from_memory = true;
        search.next         = Next::CHECK;
        if (!this->_can_check(read, search)) {
          continue;
        }
      }
      read.is_expiring = _stripe->within_hit_evacuate_window(&search.dir);

      // A hold is only good if nothing can overwrite the fragment before it, so this cannot leave the lock first.
      if (read.kind == FragmentKind::EARLIEST) {
        if (!this->_is_right(read, search)) {
          continue;
        }
        _stripe->get_preserved_dirs().acquire(search.dir, read.key);
        break;
      }
    }
    if (this->_is_right(read, search)) {
      break;
    }
  }
  read.ref = ref_to(search.dir);
  Doc::describe(std::move(search.buf), read.found);
  read.status = FragmentStatus::FOUND;
  return Step::DONE;
}

bool
StripeEngine::read(FragmentRead &read)
{
  return this->try_read(read) || this->resume(read, Search{});
}

bool
StripeEngine::resume(FragmentRead &read, Search &&search)
{
  Step const step = this->_advance(read, search);
  if (step == Step::DONE) {
    return true;
  }
  Load *load   = new Load(this, &read, std::move(search));
  read.pending = load;
  read.status  = FragmentStatus::WAITING;
  load->wait(step);
  return false;
}

void
StripeEngine::cancel(FragmentRead &read)
{
  if (read.pending) {
    static_cast<Load *>(std::exchange(read.pending, nullptr))->cancel();
  } else if (read.status == FragmentStatus::FOUND && read.kind == FragmentKind::EARLIEST) {
    this->release(read.ref);
  }
  read.status = FragmentStatus::NONE;
}

/** A scan of a stripe, which reads what the directory has heads in from the start of the stripe to the end.

    A document is looked up in the directory once it has been read, as that has many that have been replaced or removed.
 */
class StripeEngine::Walk final : public Continuation
{
public:
  Walk(StripeSM *stripe, FragmentScan *scan)
    : Continuation(scan->reader->mutex.get()),
      _stripe(stripe),
      _scan(scan),
      _start(_stripe->vol_offset_to_offset(0)),
      _end(_stripe->skip + _stripe->len),
      _has_heads((_end - _start + CHUNK - 1) / CHUNK)
  {
    SET_HANDLER(&Walk::handle);
  }

  /** Go on until there is an answer.

      @return @c false if this has to wait for that, and then calls the reader.
   */
  bool
  advance()
  {
    while (true) {
      switch (_next) {
      case Next::MAP:
        if (!this->_find_chunks()) {
          return false;
        }
        _next = Next::READ;
        break;
      case Next::READ:
        _offset = this->_skip_empty(_offset);
        if (_offset >= _end) {
          return this->_finish(FragmentStatus::ABSENT);
        }
        this->_read();
        return false;
      case Next::SEARCH: {
        STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
        if (!lock.is_locked()) {
          this->_retry();
          return false;
        }
        if (this->_find_head()) {
          _scan->status = FragmentStatus::FOUND;
          return true;
        }
        _next = Next::READ;
        break;
      }
      }
    }
  }

  /// The reader is gone.
  void
  cancel()
  {
    _scan = nullptr;
    if (!_is_reading) {
      if (_trigger) {
        _trigger->cancel_action();
      }
      delete this;
    } // The disk still writes to the buffer.
  }

private:
  enum class Next {
    MAP,    ///< Find out where there are heads.
    READ,   ///< Read from @c _offset.
    SEARCH, ///< Go on in what was read.
  };

  static constexpr int64_t CHUNK = RECOVERY_SIZE; ///< How much is read at once.

  int
  handle(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    _trigger = nullptr;
    if (!_scan) {
      delete this;
      return EVENT_DONE;
    }
    Continuation *reader = _scan->reader;
    if (std::exchange(_is_reading, false)) {
      if (DISK_BAD(_stripe->disk)) {
        _io.aio_result = -1;
      }
      if (!_io.ok()) {
        Dbg(dbg_ctl_cache_disk_error, "Scan error on disk %s, %zu bytes at %" PRId64, _stripe->hash_text.get(),
            _io.aiocb.aio_nbytes, static_cast<int64_t>(_io.aiocb.aio_offset));
        this->_finish(FragmentStatus::FAILED);
        return reader->handleEvent(FRAGMENT_EVENT_READ, nullptr);
      }
      _next = Next::SEARCH;
    }
    return this->advance() ? reader->handleEvent(FRAGMENT_EVENT_READ, nullptr) : EVENT_CONT;
  }

  /// Give the last answer. This deletes itself.
  bool
  _finish(FragmentStatus status)
  {
    _scan->pending = nullptr;
    _scan->status  = status;
    delete this;
    return true;
  }

  void
  _retry()
  {
    count_stripe_lock_contention(_stripe->cache_vol);
    _trigger = this_ethread()->schedule_in_local(this, HRTIME_MSECONDS(cache_config_mutex_retry_delay));
  }

  /** Note which chunks have heads that are on disk.

      The directory of a large stripe takes long to go through, so the lock is only held for one segment at a time.

      @return @c false if this has to wait for the lock.
   */
  bool
  _find_chunks()
  {
    Directory &directory = _stripe->directory;
    for (; _segment < directory.segments; ++_segment) {
      STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
      if (!lock.is_locked()) {
        this->_retry();
        return false;
      }
      Dir const *segment = directory.get_segment(_segment);
      for (int b = 0; b < directory.buckets; ++b) {
        Dir const *e = dir_bucket(b, segment);
        if (directory.bucket_loop_fix(e, _segment, _stripe)) {
          break;
        }
        for (; e; e = next_dir(e, segment)) {
          if (dir_offset(e) && dir_head(e) && _stripe->dir_valid(e) && _stripe->dir_agg_valid(e)) {
            size_t const chunk = (_stripe->vol_offset(e) - _start) / CHUNK;
            if (chunk < _has_heads.size()) {
              _has_heads[chunk] = true;
            }
          }
        }
      }
    }
    return true;
  }

  /// Get the first offset from @a offset on where there can be a head.
  off_t
  _skip_empty(off_t offset) const
  {
    while (offset < _end && !_has_heads[(offset - _start) / CHUNK]) {
      offset = _start + ((offset - _start) / CHUNK + 1) * CHUNK;
    }
    return offset;
  }

  void
  _read()
  {
    if (!_buf) {
      _buf = new_IOBufferData(BUFFER_SIZE_FOR_XMALLOC(CHUNK), MEMALIGNED);
    }
    EThread *thread      = this_ethread();
    _size                = std::min<off_t>(CHUNK, _end - _offset);
    _position            = 0;
    _io.aiocb.aio_fildes = _stripe->fd;
    _io.aiocb.aio_offset = _offset;
    _io.aiocb.aio_nbytes = _size;
    _io.aiocb.aio_buf    = _buf->data();
    _io.action           = this;
    _io.thread           = thread->tt == DEDICATED ? AIO_CALLBACK_THREAD_ANY : thread;
    _is_reading          = true;

    int const res = ink_aio_read(&_io);
    ink_assert(res >= 0);
  }

  /** Go on to the next head in what was read, or set where to read from after that. The caller has the stripe lock.

      @return Whether there is one.
   */
  bool
  _find_head()
  {
    while (_position < _size) {
      int64_t const left = _size - _position;
      Doc          *doc  = reinterpret_cast<Doc *>(_buf->data() + _position);
      if (left < static_cast<int64_t>(sizeof(Doc)) || doc->magic != DOC_MAGIC || doc->len < sizeof(Doc)) {
        _position += CACHE_BLOCK_SIZE;
        continue;
      }
      Dir dir;
      if (has_alternates(doc->doc_type) && doc->hlen && this->_get_entry(*doc, dir)) {
        int64_t const size = static_cast<int64_t>(sizeof(Doc)) + doc->hlen;
        if (size > left && _position > 0) {
          break; // The rest of it is read with what comes next.
        }
        if (size <= left && this->_copy(*doc, size)) {
          _scan->key  = doc->first_key;
          _scan->ref  = ref_to(dir);
          _position  += _stripe->round_to_approx_size(doc->len);
          return true;
        }
      }
      _position += _stripe->round_to_approx_size(doc->len);
    }
    _offset += _position;
    return false;
  }

  /// Get the entry that the directory has for the document at @c _position, if it is still that of its object.
  bool
  _get_entry(Doc const &doc, Dir &dir) const
  {
    Dir const *last_collision = nullptr;
    while (_stripe->directory.probe(&doc.first_key, _stripe, &dir, &last_collision)) {
      if (dir_head(&dir) && _stripe->dir_agg_valid(&dir) && _stripe->vol_offset(&dir) == _offset + _position) {
        return true;
      }
    }
    return false;
  }

  /// Give the reader its own copy of what comes before the data, as the alternates are used in place.
  bool
  _copy(Doc const &doc, int64_t size)
  {
    Ptr<IOBufferData> block = make_ptr(new_IOBufferData(iobuffer_size_to_index(size, MAX_BUFFER_SIZE_INDEX), MEMALIGNED));
    std::memcpy(block->data(), &doc, size);
    if (!Doc::decode_alternates(block)) {
      return false;
    }
    Doc::describe(std::move(block), _scan->found);
    return true;
  }

  StripeSM         *_stripe;
  FragmentScan     *_scan; ///< @c nullptr once cancelled.
  off_t             _start;
  off_t             _end;
  std::vector<bool> _has_heads; ///< For each chunk, whether a head starts in it.
  int               _segment  = 0;
  Next              _next     = Next::MAP;
  off_t             _offset   = _start; ///< Of what is in @c _buf, or is to be read next.
  int64_t           _size     = 0;      ///< How much is in @c _buf.
  int64_t           _position = 0;      ///< What is next in @c _buf.
  Ptr<IOBufferData> _buf;
  AIOCallback       _io;
  Event            *_trigger    = nullptr;
  bool              _is_reading = false;
};

bool
StripeEngine::next(FragmentScan &scan)
{
  auto *walk = static_cast<Walk *>(scan.pending);
  if (!walk) {
    walk         = new Walk(_stripe, &scan);
    scan.pending = walk;
  }
  scan.status = FragmentStatus::WAITING;
  return walk->advance();
}

void
StripeEngine::cancel(FragmentScan &scan)
{
  if (scan.pending) {
    static_cast<Walk *>(std::exchange(scan.pending, nullptr))->cancel();
  }
  scan.status = FragmentStatus::NONE;
}

bool
StripeEngine::may_have(CacheKey const &key)
{
  Dir            dir;
  Presence const presence = _stripe->find_entry(&key, &dir);
  if (presence != Presence::UNKNOWN) {
    return presence == Presence::FOUND;
  }
  STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
  Dir const *last_collision = nullptr;
  return !lock.is_locked() || _stripe->directory.probe(&key, _stripe, &dir, &last_collision);
}

/// Call @a f with the stripe lock, now or as soon as that can be had.
template <typename F>
void
StripeEngine::_with_lock(F f)
{
  struct Later : public Continuation {
    Later(StripeSM *stripe, F f) : Continuation(new_ProxyMutex()), _stripe(stripe), _f(std::move(f)) { SET_HANDLER(&Later::run); }

    int
    run(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
    {
      {
        STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
        if (!lock.is_locked()) {
          count_stripe_lock_contention(_stripe->cache_vol);
          this_ethread()->schedule_in_local(this, HRTIME_MSECONDS(cache_config_mutex_retry_delay));
          return EVENT_CONT;
        }
        _f();
      }
      delete this;
      return EVENT_DONE;
    }

    StripeSM *_stripe;
    F         _f;
  };

  STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
  if (lock.is_locked()) {
    f();
  } else {
    count_stripe_lock_contention(_stripe->cache_vol);
    this_ethread()->schedule_in_local(new Later(_stripe, std::move(f)), HRTIME_MSECONDS(cache_config_mutex_retry_delay));
  }
}

StripeWrite::StripeWrite(StripeSM *stripe, FragmentWrite *write)
  : Continuation(write->writer->mutex.get()),
    write(write),
    size(stripe->round_to_approx_size(Doc::size_for(*write))),
    _stripe(stripe)
{
  dir_clear(&dir);
  this->setThreadAffinity(write->writer->getThreadAffinity());
  SET_HANDLER(&StripeWrite::_done);
}

bool
StripeWrite::start()
{
  if (!_stripe->reserve_backlog(*this)) {
    count_hit(cache_rsb.write_backlog_failure, _stripe->cache_vol->vol_rsb.write_backlog_failure);
    return true;
  }
  return this->_queue();
}

bool
StripeWrite::_queue()
{
  bool is_done = false;
  {
    STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
    if (!lock.is_locked()) {
      count_stripe_lock_contention(_stripe->cache_vol);
      SET_HANDLER(&StripeWrite::_retry);
      this_ethread()->schedule_in_local(this, HRTIME_MSECONDS(cache_config_mutex_retry_delay));
      return false;
    }
    SET_HANDLER(&StripeWrite::_done);
    _stripe->queue_writer(this);
    is_done = !_stripe->is_io_in_progress() && _stripe->aggWrite(EVENT_CALL, this) == EVENT_RETURN;
  }
  if (is_done) {
    this->copy_to_write_buffer();
  }
  return is_done;
}

void
StripeWrite::copy_to_write_buffer()
{
  if (doc) {
    doc->copy_from(*write);
    if (cache_config_enable_checksum) {
      doc->calculate_checksum();
    }
    doc = nullptr;
    _stripe->finish_copy();
  }
}

void
StripeWrite::answer()
{
  ink_assert(!doc);
  write->pending = nullptr;
  write->status  = has_space ? StoreStatus::STORED : StoreStatus::FAILED;
  write->ref     = has_space ? StripeEngine::ref_to(dir) : FragmentRef{};
}

int
StripeWrite::_retry(int event, void *data)
{
  return this->_queue() ? this->_done(event, data) : EVENT_CONT;
}

int
StripeWrite::_done(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
{
  // Only now, with the lock of the writer, so that it does not see an answer before it is told.
  Continuation *writer = write->writer;
  this->answer();
  delete this;
  return writer->handleEvent(FRAGMENT_EVENT_STORED, nullptr);
}

bool
StripeEngine::store(FragmentWrite &write)
{
  auto *stripe_write = new StripeWrite(_stripe, &write);
  write.pending      = stripe_write;
  write.status       = StoreStatus::WAITING;
  if (!stripe_write->start()) {
    return false;
  }
  stripe_write->answer();
  delete stripe_write;
  return true;
}

PublishStatus
StripeEngine::publish(CacheKey const &object_key, std::initializer_list<FragmentChange> changes)
{
  STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
  if (!lock.is_locked()) {
    return PublishStatus::BUSY;
  }
  ink_assert(_stripe->is_position_published());
  // Nothing is moved while this has the lock.
  auto const entry_now = [&](FragmentRef ref) { return entry_of(_listener && ref ? _listener->current(object_key, ref) : ref); };
  Directory &directory = _stripe->directory;
  for (FragmentChange const &change : changes) {
    ink_assert(!change.needs_old || &change == changes.begin());
    Dir const dir      = entry_now(change.ref);
    Dir const old_dir  = entry_now(change.old);
    bool      is_there = true;
    if (!change.ref) {
      is_there = directory.remove(&change.key, _stripe, &old_dir) != 0;
    } else if (change.old) {
      is_there = directory.overwrite(&change.key, _stripe, &dir, &old_dir, change.needs_old) != 0;
    } else if (_stripe->dir_valid(&dir)) {
      directory.insert(&change.key, _stripe, &dir);
    }
    if (change.needs_old && !is_there) {
      return PublishStatus::REFUSED;
    }
  }
  return PublishStatus::DONE;
}

FragmentSizes
StripeEngine::sizes() const
{
  int const      target = _stripe->frag_size > 0 ? _stripe->frag_size : cache_config_target_fragment_size;
  uint64_t const size   = target - sizeof(Doc);
  ink_release_assert(size <= MAX_FRAG_SIZE);
  return {.target = static_cast<uint32_t>(size), .max = static_cast<uint32_t>(MAX_FRAG_SIZE)};
}

int64_t
StripeEngine::capacity() const
{
  return _stripe->len;
}

int64_t
StripeEngine::bytes_used() const
{
  if (this->has_failed()) {
    return 0;
  }
  auto const *header = _stripe->directory.header;
  if (!header->cycle) {
    return header->write_pos - _stripe->start;
  }
  return _stripe->len - _stripe->dirlen() - EVACUATION_SIZE;
}

bool
StripeEngine::has_failed() const
{
  return DISK_BAD(_stripe->disk);
}

void
StripeEngine::close()
{
  // sync_cache_dir_on_shutdown() does that for all stripes of a disk in turn.
}

bool
StripeEngine::is_behind() const
{
  return _stripe->get_bytes_pending_aggregation() > cache_config_agg_write_backlog;
}

void
StripeEngine::remove(CacheKey const &key, FragmentRef ref)
{
  this->_with_lock([this, key, dir = entry_of(ref)] {
    if (!_stripe->directory.remove(&key, _stripe, &dir)) {
      Dbg(dbg_ctl_cache_read, "the entry for %X had already moved or gone", key.slice32(0));
    }
  });
}

void
StripeEngine::keep(FragmentRef ref)
{
  this->_with_lock([this, dir = entry_of(ref)] {
    if (_stripe->dir_valid(&dir)) {
      _stripe->force_evacuate_head(&dir, dir_pinned(&dir));
    }
  });
}

void
StripeEngine::release(FragmentRef ref)
{
  this->_with_lock([this, dir = entry_of(ref)] { _stripe->get_preserved_dirs().release(dir); });
}

bool
StripeEngine::is_locked_here() const
{
  return _stripe->mutex->thread_holding == this_ethread();
}
