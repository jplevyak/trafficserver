/** @file

  Moves a fragment that would be overwritten

  @section license License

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

#include "StripeEvacuator.h"
#include "P_CacheAlternateVector.h"
#include "P_CacheDoc.h"
#include "P_CacheInternal.h"
#include "PreservationTable.h"
#include "StripeSM.h"

#include "tsutil/DbgCtl.h"

namespace
{
DbgCtl dbg_ctl_cache_evac{"cache_evac"};

ts::Metrics::Gauge::AtomicType *
active_count(CacheStatsBlock const &stats)
{
  return stats.status[static_cast<int>(CacheOpType::Evacuate)].active;
}
} // end anonymous namespace

StripeEvacuator::StripeEvacuator(StripeSM *stripe, Dir const &from, int nbytes)
  : Continuation(stripe->mutex.get()), from(from), _stripe(stripe)
{
  ts::Metrics::Gauge::increment(active_count(cache_rsb));
  ts::Metrics::Gauge::increment(active_count(stripe->cache_vol->vol_rsb));
  write.evacuator = this;
  write.dir       = from;
  write.copy      = new_IOBufferData(iobuffer_size_to_index(nbytes, MAX_BUFFER_SIZE_INDEX), MEMALIGNED);
  SET_HANDLER(&StripeEvacuator::_copied);
}

StripeEvacuator::~StripeEvacuator()
{
  ink_assert(this->mutex->thread_holding == this_ethread());
  _stripe->stripe_engine.cancel(_head);
  ts::Metrics::Gauge::decrement(active_count(cache_rsb));
  ts::Metrics::Gauge::decrement(active_count(_stripe->cache_vol->vol_rsb));
}

int
StripeEvacuator::_copied(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
{
  ink_assert(_stripe->mutex->thread_holding == this_ethread());
  Doc const *doc = reinterpret_cast<Doc const *>(write.copy->data());
  Dir const &to  = write.dir;
  DDbg(dbg_ctl_cache_evac, "moved %X o %" PRId64 " p %d new_o %" PRId64 " new_p %d", doc->key.slice32(0), dir_offset(&from),
       dir_phase(&from), dir_offset(&to), dir_phase(&to));

  EvacuationBlock *b = _stripe->get_preserved_dirs().find(from);
  if (!b) {
    delete this;
    return EVENT_DONE;
  }

  if (!dir_head(&from)) {
    EvacuationKey *evac = &b->evac_frags;
    while (evac && !(evac->key == doc->key)) {
      evac = evac->link.next;
    }
    ink_assert(evac);
    if (evac) {
      if (evac->earliest_key.fold()) {
        EvacuationBlock *earliest = nullptr;
        Dir              unused;
        if (dir_lookaside_probe(&evac->earliest_key, _stripe, &unused, &earliest)) {
          StripeEvacuator *first  = earliest->earliest_evacuator;
          first->_body_moved     += doc->data_len();
          if (first->_body_moved == first->_size) {
            dir_lookaside_fixup(&evac->earliest_key, _stripe);
            delete first;
          }
        }
      }
      _stripe->directory.overwrite(&doc->key, _stripe, &to, &from);
    }
  } else if (b->f.evacuate_head) {
    // The first_key and the key of the first fragment of a body never have the same tag (see Cache::open_write), so the tag
    // tells which this is.
    if (dir_compare_tag(&from, &doc->first_key)) {
      if (_stripe->directory.overwrite(&doc->first_key, _stripe, &to, &from)) {
        _stripe->ram_cache->fixup(&doc->first_key, static_cast<uint64_t>(dir_offset(&from)),
                                  static_cast<uint64_t>(dir_offset(&to)));
        _stripe->stripe_engine.tell_moved(doc->first_key, from, to);
      }
    } else {
      ink_assert(dir_compare_tag(&from, &doc->key));
      if (b->f.moved) {
        delete this;
        return EVENT_DONE;
      }
      // This is not always the block that the fragment was read for. If the last reader left while this waited for room in the
      // write buffer, and the fragment was to be kept after that, it has another, and maybe another evacuator. The rest of the
      // body follows the first that gets here, so that takes the block.
      b->f.moved                 = 1;
      b->f.done                  = 1;
      b->evac_frags.key          = earliest_key;
      b->evac_frags.earliest_key = earliest_key;
      b->earliest_evacuator      = this;
      _body_moved                = doc->data_len();
      dir_lookaside_insert(b, _stripe, &to);
      _head.key           = doc->first_key;
      _head.kind          = FragmentKind::HEAD;
      _head.is_for_client = false;
      _head.reader        = this;
      SET_HANDLER(&StripeEvacuator::_head_read);
      return _stripe->stripe_engine.read(_head) ? this->_head_read(FRAGMENT_EVENT_READ, nullptr) : EVENT_CONT;
    }
  }
  delete this;
  return EVENT_DONE;
}

int64_t
StripeEvacuator::_body_size()
{
  if (_head.status != FragmentStatus::FOUND) {
    return -1;
  }
  Doc                       *doc   = reinterpret_cast<Doc *>(_head.buf->data());
  CacheAlternateCodec const *codec = alternate_codec(doc->doc_type);
  if (!codec || !doc->hlen) {
    CacheKey next_key;
    next_CacheKey(&next_key, &doc->key);
    return next_key == earliest_key ? static_cast<int64_t>(doc->total_len) : -1;
  }
  CacheAlternateVector alternates;
  if (alternates.attach(*codec, doc->hdr(), doc->hlen) != doc->hlen) {
    Note("bad vector detected during evacuation");
    return -1;
  }
  int const index = get_alternate_index(&alternates, earliest_key);
  return index < 0 ? -1 : alternates.get(index)->object_size();
}

int
StripeEvacuator::_head_read(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
{
  ink_assert(_stripe->mutex->thread_holding == this_ethread());
  _size = this->_body_size();
  _head.buf.clear();
  _head.status = FragmentStatus::NONE;
  DDbg(dbg_ctl_cache_evac, "body %X has %" PRId64 " bytes, %" PRId64 " moved", earliest_key.slice32(0), _size, _body_moved);
  if (_size >= 0 && _size != _body_moved) {
    return EVENT_CONT; // The evacuator of the last fragment ends this.
  }
  if (_size < 0) {
    dir_lookaside_remove(&earliest_key, _stripe);
  } else {
    dir_lookaside_fixup(&earliest_key, _stripe);
  }
  delete this;
  return EVENT_DONE;
}
