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

#include "iocore/cache/Cache.h"
#include "iocore/cache/CacheDefs.h"
#include "P_CacheDisk.h"
#include "P_CacheDoc.h"
#include "P_CacheAlternateVector.h"
#include "P_CacheInternal.h"
#include "Stripe.h"

// must be included after the others
#include "CacheVC.h"

// aio
#include "iocore/aio/AIO.h"
#include "tscore/InkErrno.h"

// tsapi
#if DEBUG
#include "tsutil/Metrics.h"
#endif
#include "tscore/Version.h"

// inkevent
#include "iocore/eventsystem/Continuation.h"
#include "iocore/eventsystem/EThread.h"
#include "iocore/eventsystem/Event.h"
#include "iocore/eventsystem/IOBuffer.h"
#include "iocore/eventsystem/Lock.h"
#include "iocore/eventsystem/VIO.h"

// tscore
#include "tscore/ink_assert.h"
#include "tscore/ink_hrtime.h"
#include "tscore/Ptr.h"

// ts
#include "tsutil/DbgCtl.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <limits>

namespace
{
DbgCtl dbg_ctl_cache_scan{"cache_scan"};
DbgCtl dbg_ctl_cache_scan_truss{"cache_scan_truss"};
#ifdef DEBUG
DbgCtl dbg_ctl_cache_close{"cache_close"};
DbgCtl dbg_ctl_cache_reenable{"cache_reenable"};
#endif
} // end anonymous namespace

// Compilation Options
#define SCAN_WRITER_LOCK_MAX_RETRY 5
#define USELESS_REENABLES          // allow them for now

CacheVC::CacheVC() {}

VIO *
CacheVC::do_io_read(Continuation *c, int64_t nbytes, MIOBuffer *abuf)
{
  ink_assert(vio.op == VIO::READ);
  vio.set_writer(abuf);
  vio.set_continuation(c);
  vio.ndone     = 0;
  vio.nbytes    = nbytes;
  vio.vc_server = this;
#ifdef DEBUG
  ink_assert(!c || c->mutex->thread_holding);
#endif
  if (c && !trigger && !recursive) {
    trigger = c->mutex->thread_holding->schedule_imm_local(this);
  }
  return &vio;
}

VIO *
CacheVC::do_io_pread(Continuation *c, int64_t nbytes, MIOBuffer *abuf, int64_t offset)
{
  ink_assert(vio.op == VIO::READ);
  vio.set_writer(abuf);
  vio.set_continuation(c);
  vio.ndone     = 0;
  vio.nbytes    = nbytes;
  vio.vc_server = this;
  seek_to       = offset;
#ifdef DEBUG
  ink_assert(c->mutex->thread_holding);
#endif
  if (!trigger && !recursive) {
    trigger = c->mutex->thread_holding->schedule_imm_local(this);
  }
  return &vio;
}

VIO *
CacheVC::do_io_write(Continuation *c, int64_t nbytes, IOBufferReader *abuf, bool owner)
{
  ink_assert(vio.op == VIO::WRITE);
  ink_assert(!owner);
  vio.set_reader(abuf);
  vio.set_continuation(c);
  vio.ndone     = 0;
  vio.nbytes    = nbytes;
  vio.vc_server = this;
#ifdef DEBUG
  ink_assert(!c || c->mutex->thread_holding);
#endif
  if (nbytes == 0) {
    // A zero-byte write represents an empty document, while closing without a
    // write represents a header-only update.
    f.allow_empty_doc = 1;
    if (alternate.valid()) {
      alternate.set_object_size(0);
    }
  }
  if (c && !trigger && !recursive) {
    trigger = c->mutex->thread_holding->schedule_imm_local(this);
  }
  return &vio;
}

void
CacheVC::do_io_close(int alerrno)
{
  ink_assert(mutex->thread_holding == this_ethread());
  if (alerrno == -1 && vio.op == VIO::WRITE && vio.get_reader() != nullptr && vio.nbytes == 0) {
    // The write may have started with an unknown length and been finalized
    // at zero after the response framing was parsed.
    f.allow_empty_doc = 1;
    if (alternate.valid()) {
      alternate.set_object_size(0);
    }
  }
  int previous_closed = closed;
  closed              = (alerrno == -1) ? 1 : -1; // Stupid default arguments
  DDbg(dbg_ctl_cache_close, "do_io_close %p %d %d", this, alerrno, closed);
  if (!previous_closed && !recursive) {
    die();
  }
}

void
CacheVC::reenable(VIO *avio)
{
  DDbg(dbg_ctl_cache_reenable, "reenable %p", this);
#ifdef DEBUG
  ink_assert(avio->mutex->thread_holding);
#endif
  if (!trigger) {
#ifndef USELESS_REENABLES
    if (vio.op == VIO::READ) {
      if (vio.buffer.mbuf->max_read_avail() > vio.get_writer->water_mark)
        ink_assert(!"useless reenable of cache read");
    } else if (!vio.get_reader()->read_avail())
      ink_assert(!"useless reenable of cache write");
#endif
    trigger = avio->mutex->thread_holding->schedule_imm_local(this);
  }
}

void
CacheVC::reenable_re(VIO *avio)
{
  DDbg(dbg_ctl_cache_reenable, "reenable_re %p", this);
#ifdef DEBUG
  ink_assert(avio->mutex->thread_holding);
#endif
  if (!trigger) {
    if (!is_io_in_progress() && !fragment_read.is_waiting() && !recursive) {
      handleEvent(EVENT_NONE);
    } else {
      trigger = avio->mutex->thread_holding->schedule_imm_local(this);
    }
  }
}

bool
CacheVC::get_data(int i, void *data)
{
  switch (i) {
  case CACHE_DATA_ALTERNATE:
    *(static_cast<CacheAlternate **>(data)) = &alternate;
    return true;
  case CACHE_DATA_RAM_CACHE_HIT_FLAG:
    *(static_cast<int *>(data)) = f.doc_from_ram_cache;
    return true;
  default:
    break;
  }
  return false;
}

int64_t
CacheVC::get_object_size()
{
  return (this)->doc_len;
}

bool
CacheVC::set_data(int /* i ATS_UNUSED */, void * /* data */)
{
  ink_assert(!"CacheVC::set_data should not be called!");
  return true;
}

int
CacheVC::dead(int /* event ATS_UNUSED */, Event * /*e ATS_UNUSED */)
{
  ink_assert(0);
  return EVENT_DONE;
}

bool
CacheVC::unmarshal_alternates(Doc *doc, Ptr<IOBufferData> &buf)
{
  CacheAlternateCodec const *codec = alternate_codec(doc->doc_type);
  ts::VersionNumber          version(doc->v_major, doc->v_minor);

  ink_release_assert(codec != nullptr);

  // hlen is unsigned and the walk below is not. Narrowing a header length this large would
  // make the walk negative, skipping it and reporting success on a block nothing decoded.
  if (doc->hlen > static_cast<uint32_t>(std::numeric_limits<int>::max())) {
    Warning("CacheVC::unmarshal_alternates: header length %u exceeds the maximum - corrupt cache entry", doc->hlen);
    return false;
  }

  char *tmp = doc->hdr();
  int   len = doc->hlen;
  while (len > 0) {
    // The decoders read the alt header before they check any length, so a tail too short
    // to hold one has to be rejected here rather than passed down.
    if (len < codec->min_marshal_length()) {
      Warning("CacheVC::unmarshal_alternates: header block ends mid alternate - corrupt cache entry");
      return false;
    }
    int r = codec->unmarshal(tmp, len, version, buf.get());

    if (r < 0) {
      ink_assert(!"CacheVC::unmarshal_alternates: unmarshal failed");
      return false;
    }
    len -= r;
    tmp += r;
  }
  return true;
}

int
CacheVC::removeEvent(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  cancel_trigger();
  {
    STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
    if (!lock.is_locked()) {
      VC_SCHED_LOCK_RETRY();
    }
    if (_action.cancelled) {
      if (od) {
        stripe->close_write(this);
        od = nullptr;
      }
      goto Lfree;
    }
    if (!f.remove_aborted_writers) {
      if (stripe->open_write(this, true, 1)) {
        // writer  exists
        od = stripe->open_read(&key);
        ink_release_assert(od);
        od->dont_update_directory = true;
        od                        = nullptr;
      } else {
        od->dont_update_directory = true;
      }
      f.remove_aborted_writers = 1;
    }
    if (!this->read_fragment(key, FragmentKind::HEAD)) {
      return EVENT_CONT;
    }
    if (fragment_read.status == FragmentStatus::FOUND && stripe->fragments->remove(key, fragment_read.ref)) {
      if (od) {
        stripe->close_write(this);
      }
      od = nullptr;
      goto Lremoved;
    }
    ts::Metrics::Counter::increment(cache_rsb.status[static_cast<int>(CacheOpType::Remove)].failure);
    ts::Metrics::Counter::increment(stripe->cache_vol->vol_rsb.status[static_cast<int>(CacheOpType::Remove)].failure);
    if (od) {
      stripe->close_write(this);
    }
  }
  ink_assert(!stripe || this_ethread() != stripe->mutex->thread_holding);
  _action.call_back(CACHE_EVENT_REMOVE_FAILED, reinterpret_cast<void *>(-ECACHE_NO_DOC));
  goto Lfree;
Lremoved:
  _action.call_back(CACHE_EVENT_REMOVE, nullptr);
Lfree:
  return free_CacheVC(this);
}

int
CacheVC::scanStripe(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  Dbg(dbg_ctl_cache_scan_truss, "%p", this);
  if (_action.cancelled) {
    return free_CacheVC(this);
  }

  StripeSM *const                              last = stripe;
  ReplaceablePtr<CacheHostTable>::ScopedReader hosttable(&theCache->hosttable);

  const CacheHostRecord *rec = hosttable->getGenHostRec();
  if (!hostname.empty()) {
    CacheHostResult res;
    hosttable->Match(hostname, &res);
    if (res.record) {
      rec = res.record;
    }
  }

  if (!stripe) {
    if (!rec->num_vols) {
      goto Ldone;
    }
    stripe = rec->stripes[0];
  } else {
    for (int i = 0; i < rec->num_vols - 1; i++) {
      if (stripe == rec->stripes[i]) {
        stripe = rec->stripes[i + 1];
        goto Lcont;
      }
    }
    goto Ldone;
  }
Lcont:
  // free_CacheVC() takes this out of the count of the volume that it has then.
  if (last) {
    ts::Metrics::Gauge::decrement(last->cache_vol->vol_rsb.status[op_type].active);
  } else {
    ts::Metrics::Gauge::increment(cache_rsb.status[op_type].active);
  }
  ts::Metrics::Gauge::increment(stripe->cache_vol->vol_rsb.status[op_type].active);
  SET_HANDLER(&CacheVC::scanObject);
  eventProcessor.schedule_in(this, HRTIME_MSECONDS(scan_msec_delay));
  return EVENT_CONT;
Ldone:
  _action.call_back(CACHE_EVENT_SCAN_DONE, nullptr);
  return free_CacheVC(this);
}

/// Offer the alternates of one object after another, and change those that the user wants changed.
int
CacheVC::scanObject(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  Dbg(dbg_ctl_cache_scan_truss, "inside %p:scanObject", this);

  cancel_trigger();
  if (_action.cancelled) {
    return this->end_scan();
  }
  while (true) {
    if (scan->status == FragmentStatus::NONE && !stripe->fragments->next(*scan)) {
      return EVENT_CONT;
    }
    if (scan->status == FragmentStatus::ABSENT) {
      scan->status = FragmentStatus::NONE;
      SET_HANDLER(&CacheVC::scanStripe);
      eventProcessor.schedule_in(this, HRTIME_MSECONDS(scan_msec_delay));
      return EVENT_CONT;
    }
    if (scan->status != FragmentStatus::FOUND) {
      Dbg(dbg_ctl_cache_scan_truss, "done %p:scanObject", this);
      _action.call_back(CACHE_EVENT_SCAN_DONE, reinterpret_cast<void *>(-ECACHE_READ_FAIL));
      return this->end_scan();
    }
    scan->status = FragmentStatus::NONE;
    buf          = scan->buf;

    Doc *doc = reinterpret_cast<Doc *>(buf->data());
    vector.clear();
    if (this->load_alternates(&vector, doc, buf.get()) != doc->hlen ||
        std::any_of(vector.view().begin(), vector.view().end(), [](CacheAlternate const &a) { return !a.valid(); })) {
      continue;
    }

    int  hlen = 0;
    char hname[500];
    bool hostinfo_copied = false;
    bool changed         = false;
    for (int i = 0; i < vector.count(); i++) {
      if (!hostinfo_copied) {
        auto host{vector.get(i)->hostname()};
        hlen = static_cast<int>(host.length());
        memccpy(hname, host.data(), 0, 500);
        hname[hlen] = 0;
        Dbg(dbg_ctl_cache_scan, "hostname = '%s', hostlen = %d", hname, hlen);
        hostinfo_copied = true;
      }
      key = vector.get(i)->object_key();
      // Not offering one whose body is lost saves the user from a change that does nothing.
      if (!(key == doc->key) && !stripe->fragments->may_have(key)) {
        continue;
      }
      // The user can set another alternate for this one, which gets its key from here.
      earliest_key = key;
      auto result  = _action.call_back(CACHE_EVENT_SCAN_OBJECT, vector.get(i));
      if (!result) {
        return this->end_scan();
      }
      switch (*result) {
      case CACHE_SCAN_RESULT_CONTINUE:
        break;
      case CACHE_SCAN_RESULT_DELETE:
        changed = true;
        vector.remove(i, true);
        i--;
        break;
      case CACHE_SCAN_RESULT_DELETE_ALL_ALTERNATES:
        changed = true;
        vector.clear();
        break;
      case CACHE_SCAN_RESULT_UPDATE:
        if (alternate.valid()) {
          changed = true;
          vector.insert(&alternate, i);
          alternate.clear();
        }
        break;
      case CACHE_SCAN_RESULT_DONE:
        return this->end_scan();
      default:
        ink_assert(!"unexpected CACHE_SCAN_RESULT");
        break;
      }
      alternate.destroy(); // One that was set, but not to be used.
    }
    if (!changed) {
      continue;
    }
    if (!vector.count()) {
      ink_assert(hostinfo_copied);
      SET_HANDLER(&CacheVC::scanRemoveDone);
      // force remove even if there is a writer
      theCache->remove(this, &doc->first_key, static_cast<CacheFragType>(doc->doc_type),
                       std::string_view{hname, static_cast<std::string_view::size_type>(hlen)});
      return EVENT_CONT;
    }
    write_len         = 0;
    frag_type         = static_cast<CacheFragType>(doc->doc_type);
    f.use_first_key   = 1;
    f.evac_vector     = 1;
    alternate_index   = CACHE_ALT_REMOVED;
    writer_lock_retry = 0;

    first_key = key = scan->key;
    earliest_key.clear();

    SET_HANDLER(&CacheVC::scanOpenWrite);
    return scanOpenWrite(EVENT_NONE, nullptr);
  }
}

/// Go on to the next object, from the event loop, as there can be too many that are changed at once to recurse for each.
int
CacheVC::scan_next()
{
  SET_HANDLER(&CacheVC::scanObject);
  trigger = mutex->thread_holding->schedule_imm_local(this);
  return EVENT_CONT;
}

int
CacheVC::end_scan()
{
  alternate.destroy();
  stripe->fragments->cancel(*scan);
  return free_CacheVC(this);
}

int
CacheVC::scanRemoveDone(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  Dbg(dbg_ctl_cache_scan_truss, "inside %p:scanRemoveDone", this);
  Dbg(dbg_ctl_cache_scan, "remove done.");
  return this->scan_next();
}

int
CacheVC::scanOpenWrite(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  Dbg(dbg_ctl_cache_scan_truss, "inside %p:scanOpenWrite", this);
  cancel_trigger();
  if (_action.cancelled) {
    return this->end_scan();
  }
  if (writer_lock_retry > SCAN_WRITER_LOCK_MAX_RETRY) {
    auto r = _action.call_back(CACHE_EVENT_SCAN_OPERATION_BLOCKED, nullptr);
    Dbg(dbg_ctl_cache_scan, "still haven't got the writer lock, asking user..");
    if (!r || _action.cancelled) {
      return this->end_scan();
    }
    switch (*r) {
    case CACHE_SCAN_RESULT_RETRY:
      writer_lock_retry = 0;
      break;
    case CACHE_SCAN_RESULT_CONTINUE:
      return this->scan_next();
    }
  }
  bool is_current = false;
  int  ret        = 0;
  {
    STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
    if (!lock.is_locked()) {
      Dbg(dbg_ctl_cache_scan, "stripe->mutex %p:scanOpenWrite", this);
      VC_SCHED_LOCK_RETRY();
    }

    Dbg(dbg_ctl_cache_scan, "trying for writer lock");
    if (stripe->open_write(this, false, 1)) {
      writer_lock_retry++;
      trigger = mutex->thread_holding->schedule_in_local(this, scan_msec_delay);
      return EVENT_CONT;
    }
    ink_assert(this->od);
    Dbg(dbg_ctl_cache_scan, "got writer lock");

    // From here on nobody else can replace the head.
    is_current = stripe->fragments->is_current(first_key, scan->ref);
    if (is_current) {
      for (int i = 0; i < vector.count(); i++) {
        write_vector->insert(vector.get(i));
      }
      vector.clear(false);
      od->writing_vec = true;
      od->first_ref   = scan->ref;
      // The body that is in the head stays where it is, and is found by its own key from now on.
      if (Doc const *doc = reinterpret_cast<Doc const *>(buf->data()); doc->total_len) {
        od->single_doc_ref    = scan->ref;
        od->single_doc_key    = doc->key;
        od->move_resident_alt = true;
      }
      header_len = write_vector->marshal_length();
      SET_HANDLER(&CacheVC::scanUpdateDone);
      ret = do_write_call();
    } else {
      stripe->close_write(this);
    }
  }
  if (!is_current) {
    vector.clear();
    if (!_action.call_back(CACHE_EVENT_SCAN_OPERATION_FAILED, nullptr)) {
      return this->end_scan();
    }
    return this->scan_next();
  }
  if (ret == EVENT_RETURN) {
    return handleEvent(AIO_EVENT_DONE, nullptr);
  }
  return ret;
}

int
CacheVC::scanUpdateDone(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
{
  Dbg(dbg_ctl_cache_scan_truss, "inside %p:scanUpdateDone", this);
  cancel_trigger();
  set_io_not_in_progress();
  // get volume lock
  STRIPE_TRY_LOCK(lock, stripe, mutex->thread_holding);
  if (lock.is_locked()) {
    if (fragment_write.status == StoreStatus::STORED) {
      // publish the previous fragment by its own key
      stripe->fragments->publish(first_key, fragment_write.ref, od->first_ref);
      if (od->move_resident_alt) {
        stripe->fragments->publish(od->single_doc_key, od->single_doc_ref);
      }
    }
    ink_assert(stripe->open_read(&first_key));
    ink_assert(this->od);
    stripe->close_write(this);
    return this->scan_next();
  } else {
    mutex->thread_holding->schedule_in_local(this, HRTIME_MSECONDS(cache_config_mutex_retry_delay));
    return EVENT_CONT;
  }
}

void
CacheVC::set_alternate(CacheAlternate new_alternate, bool is_empty)
{
  ink_assert(!total_len);
  if (f.update) {
    new_alternate.set_object_key(update_key);
    new_alternate.set_object_size(update_len);
  } else {
    new_alternate.set_object_key(earliest_key);
    // don't know the total len yet
  }

  if (is_empty || (f.allow_empty_doc && vio.nbytes == 0)) {
    f.allow_empty_doc = 1;
    // Set the object size here to zero in case this is a cache replace where the new object
    // length is zero but the old object was not.
    new_alternate.set_object_size(0);
  } else {
    f.allow_empty_doc = 0;
  }

  alternate = new_alternate;
}

bool
CacheVC::is_pread_capable()
{
  return !f.read_from_writer_called;
}

bool
CacheVC::set_pin_in_cache(time_t time_pin)
{
  if (total_len) {
    ink_assert(!"should Pin the document before writing");
    return false;
  }
  if (vio.op != VIO::WRITE) {
    ink_assert(!"Pinning only allowed while writing objects to the cache");
    return false;
  }
  pin_in_cache = time_pin;
  return true;
}

time_t
CacheVC::get_pin_in_cache()
{
  return pin_in_cache;
}
