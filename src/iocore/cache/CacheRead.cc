/** @file

  A brief file description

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

#include "P_CacheDoc.h"
#include "P_CacheAlternateVector.h"
#include "P_CacheInternal.h"
#include "CacheVC.h"
#include "tscore/InkErrno.h"
#include "ts/ats_probe.h"

#ifdef DEBUG
#include "iocore/eventsystem/EThread.h"
#endif

namespace
{

DbgCtl dbg_ctl_cache_read{"cache_read"};
DbgCtl dbg_ctl_cache_seek{"cache_seek"};

#ifdef DEBUG

DbgCtl dbg_ctl_cache_read_agg{"cache_read_agg"};
DbgCtl dbg_ctl_cache_hit_evac{"cache_hit_evac"};

#endif

bool
is_read_while_writer_enabled(const CacheReadPolicy *policy)
{
  if (policy != nullptr) {
    return policy->is_read_while_writer_enabled();
  }
  return cache_config_read_while_writer != 0;
}

int
read_while_writer_max_retries(const CacheReadPolicy *policy)
{
  if (policy != nullptr) {
    return policy->read_while_writer_max_retries();
  }
  return cache_config_read_while_writer_max_retries;
}

int
read_while_writer_retry_delay(const CacheReadPolicy *policy)
{
  if (policy != nullptr) {
    return policy->read_while_writer_retry_delay();
  }
  return cache_read_while_writer_retry_delay;
}

} // end anonymous namespace

bool
CacheVC::read_fragment(CacheKey const &fragment_key, FragmentKind kind)
{
  if (fragment_read.status == FragmentStatus::NONE) {
    fragment_read.key           = fragment_key;
    fragment_read.kind          = kind;
    fragment_read.object_size   = doc_len;
    fragment_read.is_for_client = vio.op == VIO::READ;
    fragment_read.reader        = this;
    return stripe->fragments->read(fragment_read);
  }
  return !fragment_read.is_waiting();
}

FragmentRef
CacheVC::take_fragment()
{
  ink_assert(fragment_read.status == FragmentStatus::FOUND);
  buf                  = std::move(fragment_read.buf);
  doc_pos              = 0;
  f.doc_from_ram_cache = fragment_read.is_from_memory;
  f.compressed_in_ram  = fragment_read.was_compressed;
  fragment_read.status = FragmentStatus::NONE;
  return fragment_read.ref;
}

uint32_t
CacheVC::load_alternates(CacheAlternateVector *info, Doc *doc, RefCountObj *block_ptr)
{
  CacheAlternateCodec const *codec = alternate_codec(doc->doc_type);
  if (!codec) {
    return static_cast<uint32_t>(-1);
  }
  return info->attach(*codec, doc->hdr(), doc->hlen, block_ptr);
}

int
CacheVC::openReadFromWriterFailure(int event, Event *e)
{
  od = nullptr;
  vector.clear(false);
  ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  ts::Metrics::Counter::increment(cache_rsb.read_busy_failure);
  ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.read_busy_failure);
  _action.call_back(event, e);
  free_CacheVC(this);
  return EVENT_DONE;
}

/** The alternates a reader can choose from while an object is being written, and the writer of each.

    The alternates are copies, so a reader can select from them without the stripe lock and the writers' locks, which keep
    the originals alive.
 */
struct WriterCandidates {
  CacheAlternateVector   alternates;
  std::vector<CacheVC *> writers; ///< The writer of each alternate, or nullptr if it is already in the cache. Not to be
                                  ///< dereferenced until writer_done() has found it still writing.

  void
  add(CacheAlternate *alternate, CacheVC *writer)
  {
    CacheAlternate const copy = alternate->copy();
    alternates.insert(&copy);
    writers.push_back(writer);
  }
};

namespace
{
/// The writer openReadChooseWriter() left the choice of to openReadSelectWriter().
constexpr int EVENT_SELECT_WRITER = EVENT_RESTART_DELAYED + 1;

/// The writer, no newer than a reader that started at @a start_time, of @a alternate, or nullptr.
CacheVC *
find_writer(OpenDirEntry *od, CacheAlternate *alternate, ink_hrtime start_time)
{
  for (CacheVC *w = od->writers.head; w; w = w->opendir_link.next) {
    if (w->start_time <= start_time && alternate->is_same(w->alternate)) {
      return w;
    }
  }
  return nullptr;
}

// Holds the mutex of each writer whose state a reader examines. A writer changes that state under its own mutex only.
class WriterLocks
{
public:
  explicit WriterLocks(EThread *thread) : _thread(thread) {}
  ~WriterLocks()
  {
    for (auto &m : _held) {
      MUTEX_UNTAKE_LOCK(m, _thread);
    }
  }
  WriterLocks(WriterLocks const &)            = delete;
  WriterLocks &operator=(WriterLocks const &) = delete;

  bool
  try_lock(CacheVC *writer)
  {
    if (!MUTEX_TAKE_TRY_LOCK(writer->mutex, _thread)) {
      return false;
    }
    _held.push_back(writer->mutex);
    return true;
  }

private:
  EThread                     *_thread;
  std::vector<Ptr<ProxyMutex>> _held;
};
} // namespace

int
CacheVC::openReadChooseWriter(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */, WriterCandidates &candidates)
{
  intptr_t    err = ECACHE_DOC_BUSY;
  CacheVC    *w   = nullptr;
  WriterLocks writer_locks(mutex->thread_holding);

  ink_assert(stripe->mutex->thread_holding == mutex->thread_holding && write_vc == nullptr);

  if (!od) {
    return EVENT_RETURN;
  }

  if (!has_alternates(frag_type)) {
    ink_assert(od->num_writers == 1);
    w = od->writers.head;
    if (w->start_time > start_time) {
      od = nullptr;
      return EVENT_RETURN;
    }
    if (!writer_locks.try_lock(w)) {
      od = nullptr;
      return EVENT_RESTART;
    }
    if (w->closed < 0) {
      od = nullptr;
      return EVENT_RETURN;
    }
    if (!w->closed) {
      return -err;
    }
    write_vc = w;
  } else {
    write_vector      = &od->vector;
    int write_vec_cnt = write_vector->count();
    for (int c = 0; c < write_vec_cnt; c++) {
      vector.insert(write_vector->get(c));
    }
    // check if all the writers who came before this reader have
    // set the alternate.
    for (w = static_cast<CacheVC *>(od->writers.head); w; w = static_cast<CacheVC *>(w->opendir_link.next)) {
      if (w->start_time > start_time) {
        continue;
      }
      if (!writer_locks.try_lock(w)) {
        od = nullptr;
        vector.clear(false);
        return EVENT_RESTART;
      }
      if (w->closed < 0) {
        continue;
      }
      if (!w->closed && !is_read_while_writer_enabled(policy)) {
        return -err;
      }
      if (w->alternate_index != CACHE_ALT_INDEX_DEFAULT) {
        continue;
      }

      if (!w->closed && !w->alternate.valid()) {
        od = nullptr;
        ink_assert(!write_vc);
        vector.clear(false);
        return EVENT_CONT;
      }
      // construct the vector from the writers.
      int alt_ndx = CACHE_ALT_INDEX_DEFAULT;
      if (w->f.update) {
        // all Update cases. Need to get the alternate index.
        alt_ndx = get_alternate_index(&vector, w->update_key);
        // if its an alternate delete
        if (!w->alternate.valid()) {
          if (alt_ndx >= 0) {
            vector.remove(alt_ndx, false);
          }
          continue;
        }
      }
      if (w->alternate.valid()) {
        vector.insert(&w->alternate, alt_ndx);
      }
    }

    if (!vector.count()) {
      if (od->reading_vec) {
        // the writer(s) are reading the vector, so there is probably
        // an old vector. Since this reader came before any of the
        // current writers, we should return the old data
        od = nullptr;
        return EVENT_RETURN;
      }
      return -ECACHE_NO_DOC;
    }
    if (cache_config_select_alternate && policy) {
      // Selecting must not block under the stripe lock. Copying the alternates is only worth it when it can.
      if (policy->can_select_block()) {
        for (int i = 0; i < vector.count(); ++i) {
          candidates.add(vector.get(i), find_writer(od, vector.get(i), start_time));
        }
        vector.clear(false);
        od = nullptr;
        return EVENT_SELECT_WRITER;
      }
      alternate_index = policy->select(vector.view());
      if (alternate_index < 0) {
        return -ECACHE_ALT_MISS;
      }
    } else {
      alternate_index = 0;
    }
    write_vc = find_writer(od, vector.get(alternate_index), start_time);
    vector.clear(false);
    if (!write_vc) {
      DDbg(dbg_ctl_cache_read_agg, "%p: key: %X writer alternate different: %d", this, first_key.slice32(1), alternate_index);
      od = nullptr;
      return EVENT_RETURN;
    }

    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X eKey: %d # alts: %d, ndx: %d, # writers: %d writer: %p", this, first_key.slice32(1),
         write_vc->earliest_key.slice32(1), vector.count(), alternate_index, od->num_writers, write_vc);
  }
  return EVENT_NONE;
}

/** Select from the alternates openReadChooseWriter() collected, once the stripe lock is released.

    The writer chosen may finish while this runs, so openReadFromWriter() starts over with write_vc set, as it does after a
    retry, and checks that the writer is still there.
 */
int
CacheVC::openReadSelectWriter(WriterCandidates &candidates)
{
  ink_assert(stripe->mutex->thread_holding != this_ethread());

  alternate_index = policy->select(candidates.alternates.view());
  if (alternate_index < 0) {
    SET_HANDLER(&CacheVC::openReadFromWriterFailure);
    return openReadFromWriterFailure(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<Event *>(-ECACHE_ALT_MISS));
  }
  write_vc = candidates.writers[alternate_index];
  if (!write_vc) {
    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X writer alternate different: %d", this, first_key.slice32(1), alternate_index);
    SET_HANDLER(&CacheVC::openReadStartHead);
    return openReadStartHead(EVENT_IMMEDIATE, nullptr);
  }
  return openReadFromWriter(EVENT_IMMEDIATE, nullptr);
}

int
CacheVC::openReadFromWriter(int event, Event *e)
{
  if (!f.read_from_writer_called) {
    // Let's restart the clock from here - the first time this a reader
    // gets in this state. Its possible that the open_read was called
    // before the open_write, but the reader could not get the volume
    // lock. If we don't reset the clock here, we won't choose any writer
    // and hence fail the read request.
    start_time                = ink_get_hrtime();
    f.read_from_writer_called = 1;
  }
  cancel_trigger();
  intptr_t err = ECACHE_DOC_BUSY;
  DDbg(dbg_ctl_cache_read_agg, "%p: key: %X In openReadFromWriter", this, first_key.slice32(1));
  if (_action.cancelled) {
    od = nullptr; // only open for read so no need to close
    return free_CacheVC(this);
  }
  STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
  if (!lock.is_locked()) {
    VC_SCHED_LOCK_RETRY();
  }
  od = stripe->open_read(&first_key); // recheck in case the lock failed
  if (!od) {
    MUTEX_RELEASE(lock);
    write_vc = nullptr;
    SET_HANDLER(&CacheVC::openReadStartHead);
    return openReadStartHead(event, e);
  } else {
    ink_assert(od == stripe->open_read(&first_key));
  }
  if (!write_vc) {
    WriterCandidates candidates;
    int              ret = openReadChooseWriter(event, e, candidates);
    if (ret == EVENT_SELECT_WRITER) {
      MUTEX_RELEASE(lock);
      return openReadSelectWriter(candidates);
    } else if (ret < 0) {
      MUTEX_RELEASE(lock);
      SET_HANDLER(&CacheVC::openReadFromWriterFailure);
      return openReadFromWriterFailure(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<Event *>(ret));
    } else if (ret == EVENT_RETURN) {
      MUTEX_RELEASE(lock);
      SET_HANDLER(&CacheVC::openReadStartHead);
      return openReadStartHead(event, e);
    } else if (ret == EVENT_RESTART) {
      ink_assert(!write_vc);
      DDbg(dbg_ctl_cache_read_agg, "%p: key: %X lock miss", this, first_key.slice32(1));
      VC_SCHED_WRITER_LOCK_RETRY();
    } else if (ret == EVENT_CONT) {
      ink_assert(!write_vc);
      if (writer_lock_retry < read_while_writer_max_retries(policy)) {
        VC_SCHED_WRITER_RETRY(read_while_writer_retry_delay(policy));
      } else {
        return openReadFromWriterFailure(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<Event *>(-err));
      }
    } else {
      ink_assert(write_vc);
    }
  } else {
    if (writer_done()) {
      MUTEX_RELEASE(lock);
      DDbg(dbg_ctl_cache_read_agg, "%p: key: %X writer %p has left, continuing as normal read", this, first_key.slice32(1),
           write_vc);
      od       = nullptr;
      write_vc = nullptr;
      SET_HANDLER(&CacheVC::openReadStartHead);
      return openReadStartHead(event, e);
    }
  }
  OpenDirEntry *cod = od;
  od                = nullptr;
  // The writer changes its state under its own mutex only.
  CACHE_TRY_LOCK(writer_lock, write_vc->mutex, mutex->thread_holding);
  if (!writer_lock.is_locked()) {
    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X lock miss", this, first_key.slice32(1));
    VC_SCHED_WRITER_LOCK_RETRY();
  }
  // someone is currently writing the document
  if (write_vc->closed < 0) {
    MUTEX_RELEASE(writer_lock);
    MUTEX_RELEASE(lock);
    write_vc = nullptr;
    // writer aborted, continue as if there is no writer
    SET_HANDLER(&CacheVC::openReadStartHead);
    return openReadStartHead(EVENT_IMMEDIATE, nullptr);
  }
  // allow reading from unclosed writer for types with alternates only.
  ink_assert(has_alternates(frag_type) || write_vc->closed);
  if (!write_vc->closed && !write_vc->fragment) {
    if (!is_read_while_writer_enabled(policy) || !has_alternates(frag_type) ||
        writer_lock_retry >= read_while_writer_max_retries(policy)) {
      MUTEX_RELEASE(writer_lock);
      MUTEX_RELEASE(lock);
      return openReadFromWriterFailure(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<Event *>(-err));
    }
    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X writer: closed:%d, fragment:%d, retry: %d", this, first_key.slice32(1),
         write_vc->closed, write_vc->fragment, writer_lock_retry);
    VC_SCHED_WRITER_RETRY(read_while_writer_retry_delay(policy));
  }
  MUTEX_RELEASE(lock);

  if (!write_vc->io.ok()) {
    return openReadFromWriterFailure(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<Event *>(-err));
  }
  if (has_alternates(frag_type)) {
    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X passed stage 1, closed: %d, frag: %d", this, first_key.slice32(1), write_vc->closed,
         write_vc->fragment);
    if (!write_vc->alternate.valid()) {
      return openReadFromWriterFailure(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<Event *>(-err));
    }
    alternate = write_vc->alternate.copy();
    vector.insert(&alternate);
    key                 = alternate.object_key();
    write_vc->f.readers = 1;
    ATS_PROBE6(cache_rww_reader_attach, stripe->fd, first_key.slice64(0), reinterpret_cast<intptr_t>(this),
               reinterpret_cast<intptr_t>(write_vc), cod->num_writers, write_vc->total_len);
    if (!(write_vc->f.update && write_vc->total_len == 0)) {
      key = write_vc->earliest_key;
      // The writer's own alternate keeps the key of the body it replaces until the writer closes. The user of this reader can
      // base an update on this alternate, so its key has to name the body that its length describes.
      alternate.set_object_key(key);
      if (!write_vc->closed) {
        alternate.set_object_size(write_vc->vio.nbytes);
      } else {
        alternate.set_object_size(write_vc->total_len);
      }
    } else {
      key = write_vc->update_key;
      ink_assert(write_vc->closed);
      DDbg(dbg_ctl_cache_read_agg, "%p: key: %X writer header update", this, first_key.slice32(1));
      // Update case (b) : grab doc_len from the writer's alternate
      doc_len = alternate.object_size();
      if (write_vc->update_key == cod->single_doc_key && (cod->move_resident_alt || write_vc->f.rewrite_resident_alt) &&
          write_vc->first_buf.get()) {
        // the resident alternate is being updated and its a
        // header only update. The first_buf of the writer has the
        // document body.
        Doc *doc   = reinterpret_cast<Doc *>(write_vc->first_buf->data());
        writer_buf = new_IOBufferBlock(write_vc->first_buf, doc->data_len(), doc->prefix_len());
        MUTEX_RELEASE(writer_lock);
        ink_assert(doc_len == doc->data_len());
        length            = doc_len;
        f.single_fragment = 1;
        doc_pos           = 0;
        earliest_key      = key;
        first_ref = earliest_ref = FragmentRef{};
        SET_HANDLER(&CacheVC::openReadFromWriterMain);
        ts::Metrics::Counter::increment(cache_rsb.read_busy_success);
        ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.read_busy_success);

        return callcont(CACHE_EVENT_OPEN_READ);
      }
      // want to snarf the new headers from the writer
      // and then continue as if nothing happened
      MUTEX_RELEASE(writer_lock);
      SET_HANDLER(&CacheVC::openReadStartEarliest);
      return openReadStartEarliest(event, e);
    }
  } else {
    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X without alternates passed stage 1", this, first_key.slice32(1));
    key = write_vc->earliest_key;
  }
  if (write_vc->fragment) {
    doc_len = write_vc->vio.nbytes;
    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X closed: %d, fragment: %d, len: %" PRIu64 " starting first fragment", this,
         first_key.slice32(1), write_vc->closed, write_vc->fragment, doc_len);
    MUTEX_RELEASE(writer_lock);
    // either a header + body update or a new document
    SET_HANDLER(&CacheVC::openReadStartEarliest);
    return openReadStartEarliest(event, e);
  }
  writer_buf    = write_vc->blocks;
  writer_offset = write_vc->offset;
  length        = write_vc->length;
  // copy the vector
  f.single_fragment = !write_vc->fragment; // single fragment doc
  doc_pos           = 0;
  earliest_key      = write_vc->earliest_key;
  ink_assert(earliest_key == key);
  doc_len   = write_vc->total_len;
  first_ref = earliest_ref = FragmentRef{};
  DDbg(dbg_ctl_cache_read_agg, "%p: key: %X %X: single fragment read", this, first_key.slice32(1), key.slice32(0));
  MUTEX_RELEASE(writer_lock);
  SET_HANDLER(&CacheVC::openReadFromWriterMain);
  ts::Metrics::Counter::increment(cache_rsb.read_busy_success);
  ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.read_busy_success);
  return callcont(CACHE_EVENT_OPEN_READ);
}

int
CacheVC::openReadFromWriterMain(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  cancel_trigger();
  if (seek_to) {
    vio.ndone = seek_to;
    seek_to   = 0;
  }
  IOBufferBlock *b     = nullptr;
  int64_t        ntodo = vio.ntodo();
  if (ntodo <= 0) {
    return EVENT_CONT;
  }
  if (length < (static_cast<int64_t>(doc_len)) - vio.ndone) {
    DDbg(dbg_ctl_cache_read_agg, "truncation %X", first_key.slice32(1));
    if (is_action_tag_set("cache")) {
      ink_release_assert(false);
    }
    Warning("Document %X truncated at %" PRId64 " of %" PRIu64 ", reading from writer", first_key.slice32(1), vio.ndone, doc_len);
    return calluser(VC_EVENT_ERROR);
  }
  /* its possible that the user did a do_io_close before
     openWriteWriteDone was called. */
  if (length > (static_cast<int64_t>(doc_len)) - vio.ndone) {
    int64_t skip_bytes = length - (doc_len - vio.ndone);
    iobufferblock_skip(writer_buf.get(), &writer_offset, &length, skip_bytes);
  }
  int64_t bytes = length;
  if (bytes > vio.ntodo()) {
    bytes = vio.ntodo();
  }
  if (vio.ndone >= static_cast<int64_t>(doc_len)) {
    ink_assert(bytes <= 0);
    // reached the end of the document and the user still wants more
    return calluser(VC_EVENT_EOS);
  }
  b          = iobufferblock_clone(writer_buf.get(), writer_offset, bytes);
  writer_buf = iobufferblock_skip(writer_buf.get(), &writer_offset, &length, bytes);
  vio.get_writer()->append_block(b);
  vio.ndone += bytes;
  if (vio.ntodo() <= 0) {
    return calluser(VC_EVENT_READ_COMPLETE);
  } else {
    return calluser(VC_EVENT_READ_READY);
  }
}

int
CacheVC::openReadClose(int event, Event * /* e ATS_UNUSED */)
{
  cancel_trigger();
  if (is_io_in_progress()) {
    if (event != AIO_EVENT_DONE) {
      return EVENT_CONT;
    }
    set_io_not_in_progress();
  }
  FragmentEngine *fragments = stripe->fragments;
  fragments->cancel(fragment_read);
  if (f.hit_evacuate && closed > 0 && first_ref) {
    fragments->keep(first_ref);
    if (!f.single_fragment) {
      fragments->keep(earliest_ref);
    }
  }
  if (f.is_earliest_held) {
    fragments->release(earliest_ref);
  }
  return free_CacheVC(this);
}

int
CacheVC::openReadReadDone(int event, Event *e)
{
  cancel_trigger();
  // A reenable while the fragment is read ends up here.
  if (event == EVENT_IMMEDIATE || fragment_read.is_waiting() || fragment_read.status == FragmentStatus::NONE) {
    return EVENT_CONT;
  }

  if (fragment_read.status == FragmentStatus::FOUND) {
    this->take_fragment();
    fragment++;
    doc_pos = reinterpret_cast<Doc *>(buf->data())->prefix_len();
    next_CacheKey(&key, &key);
    SET_HANDLER(&CacheVC::openReadMain);
    return openReadMain(event, e);
  }

  bool const is_absent        = fragment_read.status == FragmentStatus::ABSENT;
  bool const had_other_object = fragment_read.had_other_object;
  fragment_read.status        = FragmentStatus::NONE;
  if (is_absent && write_vc) {
    if (f.writer_left) {
      SET_HANDLER(&CacheVC::openReadCheckWriter);
      return openReadCheckWriter(event, e);
    }
    if (!had_other_object || writer_lock_retry < read_while_writer_max_retries(policy)) {
      DDbg(dbg_ctl_cache_read_agg, "%p: key: %X ReadRead retrying: %" PRId64, this, first_key.slice32(1), vio.ndone);
      ATS_PROBE6(cache_rww_reader_starve, stripe->fd, reinterpret_cast<intptr_t>(this), first_key.slice64(0), vio.ndone, doc_len,
                 writer_lock_retry);
      SET_HANDLER(&CacheVC::openReadNext);
      VC_SCHED_WRITER_RETRY(read_while_writer_retry_delay(policy)); // wait for writer
    }
    DDbg(dbg_ctl_cache_read_agg, "%p: key: %X ReadRead retries exhausted, bailing..: %" PRId64, this, first_key.slice32(1),
         vio.ndone);
    // Not EOS: a client that does not know the object's size takes that for its end. The document is not bad, only unfinished,
    // so its directory entry stays.
    return calluser(VC_EVENT_ERROR);
  }

  if (is_absent && !had_other_object && is_action_tag_set("cache")) {
    ink_release_assert(false);
  }
  char       text[CRYPTO_HEX_SIZE];
  auto const url = policy ? policy->describe() : std::string{};
  Warning("Document %s truncated at %" PRId64 " of %" PRIu64 ", url[%s] .. clearing", earliest_key.toHexStr(text), vio.ndone,
          doc_len, url.c_str());
  stripe->fragments->remove(earliest_key, earliest_ref);
  return calluser(VC_EVENT_ERROR);
}

/** The writer has left and there is no next fragment. So either it wrote all of the object, or it gave up.

    Only in the first case is the first fragment still there.
 */
int
CacheVC::openReadCheckWriter(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  cancel_trigger();
  if (!this->read_fragment(earliest_key, FragmentKind::BODY)) {
    return EVENT_CONT;
  }
  bool const is_complete = fragment_read.status == FragmentStatus::FOUND && fragment_read.ref == earliest_ref;
  fragment_read.buf.clear();
  fragment_read.status = FragmentStatus::NONE;
  DDbg(dbg_ctl_cache_read_agg, "%p: key: %X writer %s: %" PRId64, this, first_key.slice32(1), is_complete ? "complete" : "aborted",
       vio.ndone);
  // If the client asks for more then this looks again.
  SET_HANDLER(&CacheVC::openReadMain);
  if (is_complete) {
    doc_len = vio.ndone;
    return calluser(VC_EVENT_EOS);
  }
  return calluser(VC_EVENT_ERROR);
}

/// Read the next fragment, whose key is @c key.
int
CacheVC::openReadNext(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  cancel_trigger();
  // Look for the writer first. Otherwise it could write this fragment, and leave, after that was looked for.
  if (write_vc && !f.writer_left) {
    STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
    if (!lock.is_locked()) {
      SET_HANDLER(&CacheVC::openReadNext);
      VC_SCHED_LOCK_RETRY();
    }
    f.writer_left = writer_done();
  }
  SET_HANDLER(&CacheVC::openReadReadDone);
  if (!this->read_fragment(key, FragmentKind::BODY)) {
    return EVENT_CONT;
  }
  return openReadReadDone(FRAGMENT_EVENT_READ, nullptr);
}

int
CacheVC::openReadMain(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  cancel_trigger();
  Doc           *doc   = reinterpret_cast<Doc *>(buf->data());
  int64_t        ntodo = vio.ntodo();
  int64_t        bytes = doc->len - doc_pos;
  IOBufferBlock *b     = nullptr;
  if (seek_to) { // handle do_io_pread
    if (seek_to >= doc_len) {
      vio.ndone = doc_len;
      return calluser(VC_EVENT_EOS);
    }
    CacheAlternate::FragOffset *frags = alternate.frag_offsets();
    if (dbg_ctl_cache_seek.on()) {
      char b[CRYPTO_HEX_SIZE], c[CRYPTO_HEX_SIZE];
      Dbg(dbg_ctl_cache_seek, "Seek @ %" PRId64 " in %s from #%d @ %" PRId64 "/%d:%s", seek_to, first_key.toHexStr(b), fragment,
          doc_pos, doc->len, doc->key.toHexStr(c));
    }
    /* Because single fragment objects can migrate to hang off an alt vector
       they can appear to the VC as multi-fragment when they are not really.
       The essential difference is the existence of a fragment table.
    */
    if (frags) {
      int                        target   = 0;
      CacheAlternate::FragOffset next_off = frags[target];
      int                        lfi      = static_cast<int>(alternate.frag_offset_count()) - 1;
      ink_assert(lfi >= 0); // because it's not a single frag doc.

      /* Note: frag[i].offset is the offset of the first byte past the
         i'th fragment. So frag[0].offset is the offset of the first
         byte of fragment 1. In addition the # of fragments is one
         more than the fragment table length, the start of the last
         fragment being the last offset in the table.
      */
      if (fragment == 0 || seek_to < frags[fragment - 1] || (fragment <= lfi && frags[fragment] <= seek_to)) {
        // search from frag 0 on to find the proper frag
        while (seek_to >= next_off && target < lfi) {
          next_off = frags[++target];
        }
        if (target == lfi && seek_to >= next_off) {
          ++target;
        }
      } else { // shortcut if we are in the fragment already
        target = fragment;
      }
      if (target != fragment) {
        // Lread will read the next fragment always, so if that
        // is the one we want, we don't need to do anything
        int cfi = fragment;
        --target;
        while (target > fragment) {
          next_CacheKey(&key, &key);
          ++fragment;
        }
        while (target < fragment) {
          prev_CacheKey(&key, &key);
          --fragment;
        }

        if (dbg_ctl_cache_seek.on()) {
          char target_key_str[CRYPTO_HEX_SIZE];
          key.toHexStr(target_key_str);
          DbgPrint(dbg_ctl_cache_seek, "Seek #%d @ %" PRId64 " -> #%d @ %" PRId64 ":%s", cfi, doc_pos, target, seek_to,
                   target_key_str);
        }
        goto Lread;
      }
    }
    doc_pos = doc->prefix_len() + seek_to;
    if (fragment && frags) {
      doc_pos -= static_cast<int64_t>(frags[fragment - 1]);
    }
    vio.ndone = 0;
    seek_to   = 0;
    ntodo     = vio.ntodo();
    bytes     = doc->len - doc_pos;
    if (dbg_ctl_cache_seek.on()) {
      char target_key_str[CRYPTO_HEX_SIZE];
      DbgPrint(dbg_ctl_cache_seek, "Read # %d @ %" PRId64 "/%d for %" PRId64 " %s", fragment, doc_pos, doc->len, bytes,
               key.toHexStr(target_key_str));
    }

    // This shouldn't happen for assets with alternates but it does
    // occasionally in production. This is a temporary fix
    // to clean up broken objects until the root cause can
    // be found. It must be the case that either the fragment
    // offsets are incorrect or a fragment table isn't being
    // created when it should be.
    if (has_alternates(frag_type) && bytes < 0) {
      char xt[CRYPTO_HEX_SIZE];
      char yt[CRYPTO_HEX_SIZE];

      int64_t prev_frag_size = 0;
      if (fragment && frags) {
        prev_frag_size = static_cast<int64_t>(frags[fragment - 1]);
      }

      Warning("cache_seek range request bug: read %s targ %s - %s frag # %d (prev_frag %" PRId64 ") @ %" PRId64 "/%d for %" PRId64
              " tot %" PRId64 " url '%s'",
              doc->key.toHexStr(xt), key.toHexStr(yt), f.single_fragment ? "single" : "multi", fragment, prev_frag_size, doc_pos,
              doc->len, bytes, doc->total_len, policy ? policy->describe().c_str() : "");

      doc->magic = DOC_CORRUPT;

      ts::Metrics::Counter::increment(cache_rsb.read_seek_fail);
      ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.read_seek_fail);

      stripe->fragments->remove(earliest_key, earliest_ref);
      return calluser(VC_EVENT_ERROR);
    }
  }
  if (ntodo <= 0) {
    return EVENT_CONT;
  }
  if (vio.get_writer()->max_read_avail() > vio.get_writer()->water_mark && vio.ndone) { // initiate read of first block
    return EVENT_CONT;
  }
  if ((bytes <= 0) && vio.ntodo() >= 0) {
    goto Lread;
  }
  if (bytes > vio.ntodo()) {
    bytes = vio.ntodo();
  }
  b           = new_IOBufferBlock(buf, bytes, doc_pos);
  b->_buf_end = b->_end;
  vio.get_writer()->append_block(b);
  vio.ndone += bytes;
  doc_pos   += bytes;
  if (vio.ntodo() <= 0) {
    return calluser(VC_EVENT_READ_COMPLETE);
  } else {
    if (calluser(VC_EVENT_READ_READY) == EVENT_DONE) {
      return EVENT_DONE;
    }
    // we have to keep reading until we give the user all the
    // bytes it wanted or we hit the watermark.
    if (vio.ntodo() > 0 && !vio.get_writer()->high_water()) {
      goto Lread;
    }
    return EVENT_CONT;
  }
Lread: {
  if (vio.ndone >= static_cast<int64_t>(doc_len)) {
    // reached the end of the document and the user still wants more
    return calluser(VC_EVENT_EOS);
  }
  writer_lock_retry = 0;
  return openReadNext(EVENT_NONE, nullptr);
}
}

int
CacheVC::openReadStartEarliest(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  int call_result = 0;
  cancel_trigger();
  if (_action.cancelled) {
    stripe->fragments->cancel(fragment_read);
    return openReadClose(EVENT_NONE, nullptr);
  }
  if (!this->read_fragment(key, FragmentKind::EARLIEST)) {
    return EVENT_CONT;
  }
  if (fragment_read.status == FragmentStatus::FOUND) {
    earliest_ref       = this->take_fragment();
    f.is_earliest_held = 1;
    Doc const *doc     = reinterpret_cast<Doc *>(buf->data());
    earliest_key       = key;
    doc_pos            = doc->prefix_len();
    next_CacheKey(&key, &doc->key);
    if (fragment_read.is_expiring &&
        (!cache_config_hit_evacuate_size_limit || doc_len <= static_cast<uint64_t>(cache_config_hit_evacuate_size_limit))) {
      f.hit_evacuate = 1;
    }
    goto Lsuccess;
  }
  if (fragment_read.status == FragmentStatus::ABSENT) {
    STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
    if (!lock.is_locked()) {
      VC_SCHED_LOCK_RETRY();
    }
    // read has detected that alternate does not exist in the cache.
    // rewrite the vector.
    if (!f.read_from_writer_called && has_alternates(frag_type)) {
      // don't want any writers while we are evacuating the vector
      if (!stripe->open_write(this, false, 1)) {
        Doc       *doc1      = reinterpret_cast<Doc *>(first_buf->data());
        bool const is_loaded = this->load_alternates(write_vector, doc1) == doc1->hlen;
        ink_assert(is_loaded && write_vector->count() > 0);
        // A vector that did not load may not have an alternate at this index.
        if (is_loaded) {
          write_vector->remove(alternate_index, true);
        }
        // if the vector had one alternate, delete it's directory entry
        if (!is_loaded || !write_vector->count()) {
          // sometimes the delete fails when there is a race and another read
          // finds that the directory entry has been overwritten
          // (cannot assert on the return value)
          stripe->fragments->remove(first_key, first_ref);
        } else {
          buf                  = nullptr;
          fragment_read.status = FragmentStatus::NONE;
          write_len            = 0;
          header_len           = write_vector->marshal_length();
          f.evac_vector        = 1;
          f.use_first_key      = 1;
          key                  = first_key;
          // always use od->first_ref to replace a head.
          // If an evacuation happens while a vector is being updated
          // the evacuator changes the od->first_ref to the copy
          // that it published
          od->first_ref   = first_ref;
          od->writing_vec = true;

          earliest_key.clear();

          // set up this VC as a alternate delete write_vc
          vio.op          = VIO::WRITE;
          total_len       = 0;
          f.update        = 1;
          alternate_index = CACHE_ALT_REMOVED;
          /////////////////////////////////////////////////////////////////
          // change to create a directory entry for a resident alternate //
          // when another alternate does not exist.                      //
          /////////////////////////////////////////////////////////////////
          if (doc1->total_len > 0) {
            od->move_resident_alt = true;
            od->single_doc_key    = doc1->key;
            od->single_doc_ref    = first_ref;
          }
          SET_HANDLER(&CacheVC::openReadVecWrite);
          if ((call_result = do_write_call()) == EVENT_RETURN) {
            goto Lcallreturn;
          }
          return call_result;
        }
      }
    }
    // open write failure - another writer, so don't modify the vector
    if (od) {
      stripe->close_write(this);
    }
  }
  ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  _action.call_back(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<void *>(-ECACHE_NO_DOC));
  return free_CacheVC(this);
Lcallreturn:
  return handleEvent(AIO_EVENT_DONE, nullptr); // hopefully a tail call
Lsuccess:
  if (write_vc) {
    ts::Metrics::Counter::increment(cache_rsb.read_busy_success);
    ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.read_busy_success);
  }
  SET_HANDLER(&CacheVC::openReadMain);
  return callcont(CACHE_EVENT_OPEN_READ);
}

// create the directory entry after the vector has been evacuated
// the volume lock has been taken when this function is called
int
CacheVC::openReadVecWrite(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  cancel_trigger();
  set_io_not_in_progress();
  ink_assert(od);
  od->writing_vec = false;
  if (_action.cancelled) {
    return openWriteCloseDir(EVENT_IMMEDIATE, nullptr);
  }
  {
    STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
    if (!lock.is_locked()) {
      VC_SCHED_LOCK_RETRY();
    }
    if (io.ok()) {
      ink_assert(f.evac_vector);
      ink_assert(has_alternates(frag_type));
      ink_assert(!buf);
      f.evac_vector   = false;
      f.update        = 0;
      alternate_index = CACHE_ALT_INDEX_DEFAULT;
      f.use_first_key = 0;
      vio.op          = VIO::READ;
      stripe->fragments->replace(first_key, fragment_write.ref, od->first_ref);
      if (od->move_resident_alt) {
        stripe->fragments->publish(od->single_doc_key, od->single_doc_ref);
      }
      stripe->close_write(this);
      vector.clear();
      // Start over rather than select from the vector in memory: selecting can block, which it must not under the stripe
      // lock, and this case is rare.
      goto Lrestart;
    } else {
      stripe->close_write(this);
    }
  }

  ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  _action.call_back(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<void *>(-ECACHE_ALT_MISS));
  return free_CacheVC(this);
Lrestart:
  SET_HANDLER(&CacheVC::openReadStartHead);
  return openReadStartHead(EVENT_IMMEDIATE, nullptr);
}

/** Read the head of the object and choose an alternate.

    A writer is looked for before the head is, and never after. It stores the head before it leaves, so one of them is found.
 */
int
CacheVC::openReadStartHead(int event, Event *e)
{
  intptr_t err = ECACHE_NO_DOC;
  Doc     *doc = nullptr;
  cancel_trigger();
  set_io_not_in_progress();
  if (_action.cancelled) {
    stripe->fragments->cancel(fragment_read);
    return free_CacheVC(this);
  }
  uint64_t const writers = stripe->open_dir.writers_of(key);
  if (fragment_read.status == FragmentStatus::NONE && !f.read_from_writer_called && OpenDir::is_any(writers)) {
    STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
    if (!lock.is_locked()) {
      f.tell_of_writer = 0;
      VC_SCHED_LOCK_RETRY();
    }
    if (stripe->open_read(&key)) {
      MUTEX_RELEASE(lock);
      if (f.lookup) {
        // A lookup fails while the document is being written.
        err = ECACHE_DOC_BUSY;
        goto Ldone;
      }
      if (f.tell_of_writer) {
        _action.continuation->handleEvent(CACHE_EVENT_OPEN_READ_RWW, nullptr);
      }
      SET_HANDLER(&CacheVC::openReadFromWriter);
      return handleEvent(EVENT_IMMEDIATE, nullptr);
    }
  }
  if (fragment_read.status == FragmentStatus::NONE) {
    writers_seen = writers;
  }
  if (!this->read_fragment(key, FragmentKind::HEAD)) {
    f.tell_of_writer = 0;
    return EVENT_CONT;
  }
  if (fragment_read.status != FragmentStatus::FOUND) {
    // A writer can have come since that was looked for, and have replaced the head, and even have left.
    if (fragment_read.status == FragmentStatus::ABSENT && !f.looked_again && !f.read_from_writer_called &&
        writers != writers_seen) {
      f.looked_again       = 1;
      fragment_read.status = FragmentStatus::NONE;
      return openReadStartHead(event, e);
    }
    goto Ldone;
  }
  first_ref = earliest_ref = this->take_fragment();
  doc                      = reinterpret_cast<Doc *>(buf->data());
  if (f.lookup) {
    goto Lookup;
  }
  // Alternate selection reads the cached metadata in place. It may be shared with other readers, so nothing here may
  // write it.
  CacheAlternate *alternate_tmp;
  if (has_alternates(frag_type)) {
    uint32_t uml;
    ink_assert(doc->hlen);
    if (!doc->hlen) {
      goto Ldone;
    }
    if ((uml = this->load_alternates(&vector, doc)) != doc->hlen) {
      Note("OpenReadHead failed for cachekey %X : vector inconsistency - "
           "unmarshalled %d expecting %d in %d (base=%zu, ver=%d:%d) "
           "- vector n=%d %s",
           key.slice32(0), uml, doc->hlen, doc->len, sizeof(Doc), doc->v_major, doc->v_minor, vector.count(),
           alternate_codec(frag_type)->describe_block(doc->hdr(), doc->hlen).c_str());
      err = ECACHE_BAD_META_DATA;
      goto Lremove;
    }
    if (vector.count() == 0) {
      err = ECACHE_ALT_MISS;
      goto Ldone;
    }
    if (cache_config_select_alternate && policy) {
      alternate_index = policy->select(vector.view());
      if (alternate_index < 0) {
        err = ECACHE_ALT_MISS;
        goto Ldone;
      }
    } else {
      alternate_index = 0;
    }
    alternate_tmp = vector.get(alternate_index);
    if (!alternate_tmp->valid()) {
      Note("OpenReadHead failed for cachekey %X : alternate inconsistency", key.slice32(0));
      goto Lremove;
    }

    alternate = *alternate_tmp;
    key       = alternate.object_key();
    doc_len   = alternate.object_size();
    if (key == doc->key) { // is this my data?
      f.single_fragment = doc->single_fragment();
      ink_assert(f.single_fragment); // otherwise need to read earliest
      ink_assert(doc->hlen);
      doc_pos = doc->prefix_len();
      next_CacheKey(&key, &doc->key);
    } else {
      f.single_fragment = false;
    }

    // Now that we have selected an alternate, validate that the content length and object size match
    if (!alternate.is_size_consistent(static_cast<int64_t>(doc_len))) {
      Warning("OpenReadHead failed for cachekey %X : alternate content length doesn't match doc_len %" PRIu64, key.slice32(0),
              doc_len);
      ts::Metrics::Counter::increment(cache_rsb.read_invalid);
      ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.read_invalid);
      err = ECACHE_BAD_META_DATA;
      goto Ldone;
    }

  } else {
    next_CacheKey(&key, &doc->key);
    f.single_fragment = doc->single_fragment();
    doc_pos           = doc->prefix_len();
    doc_len           = doc->total_len;
  }

  if (dbg_ctl_cache_read.on()) { // amc debug
    char xt[CRYPTO_HEX_SIZE], yt[CRYPTO_HEX_SIZE];
    DbgPrint(dbg_ctl_cache_read, "CacheReadStartHead - read %s target %s - %s %d of %" PRId64 " bytes, %d fragments",
             doc->key.toHexStr(xt), key.toHexStr(yt), f.single_fragment ? "single" : "multi", doc->len, doc->total_len,
             alternate.frag_offset_count());
  }
  // the first fragment might have been gc'ed. Make sure the first
  // fragment is there before returning CACHE_EVENT_OPEN_READ
  // For zero-length documents, don't attempt to read additional fragments.
  if (doc_len == 0 && !f.single_fragment) {
    f.single_fragment = true;
  }
  if (!f.single_fragment) {
    goto Learliest;
  }

  if (fragment_read.is_expiring &&
      (!cache_config_hit_evacuate_size_limit || doc_len <= static_cast<uint64_t>(cache_config_hit_evacuate_size_limit))) {
    f.hit_evacuate = 1;
  }

  first_buf = buf;
  goto Lsuccess;

Lremove:
  return fail_and_remove_head(err);
Ldone:
  if (!f.lookup) {
    ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
    ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
    _action.call_back(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<void *>(-err));
  } else {
    ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Lookup)].failure);
    ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Lookup)].failure);
    _action.call_back(CACHE_EVENT_LOOKUP_FAILED, reinterpret_cast<void *>(-err));
  }
  return free_CacheVC(this);
Lsuccess:
  SET_HANDLER(&CacheVC::openReadMain);
  return callcont(CACHE_EVENT_OPEN_READ);
Lookup:
  ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Lookup)].success);
  ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Lookup)].success);
  _action.call_back(CACHE_EVENT_LOOKUP, nullptr);
  return free_CacheVC(this);
Learliest:
  first_buf    = buf;
  buf          = nullptr;
  earliest_key = key;
  earliest_ref = FragmentRef{};
  SET_HANDLER(&CacheVC::openReadStartEarliest);
  return openReadStartEarliest(event, e);
}

/** The client will fetch and store a new copy, which the bad head would hide.

    So if the engine can remove that at once then it is gone before the client hears of it. If not then the miss does not wait
    for it, and a write that the client starts before then can still fail.
 */
int
CacheVC::fail_and_remove_head(intptr_t err)
{
  ink_assert(!f.lookup);
  // The client must not be called back under the stripe lock.
  ink_assert(stripe->mutex->thread_holding != this_ethread());
  stripe->fragments->remove(first_key, first_ref);
  ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Read)].failure);
  _action.call_back(CACHE_EVENT_OPEN_READ_FAILED, reinterpret_cast<void *>(-err));
  return free_CacheVC(this);
}
