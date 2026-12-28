/** @file

  Unit tests for StripeSM::aggWriteDone.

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

#include "main.h"
#include "test_doubles.h"

#include "../P_CacheDir.h"
#include "../P_CacheInternal.h"

#include <array>
#include <cerrno>
#include <memory>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{

void
init_writer(FakeVC &vc, StripeSM *stripe)
{
  vc.mutex = stripe->mutex;
  vc.shard = &stripe->shard;
  rand_CacheKey(&vc.key);
  vc.set_test_data("yay", 4);
  vc.set_write_len(4);
}

// The doc of a head writer carries earliest_key, but openWriteCloseHeadDone registers its entry under first_key.
void
init_head_writer(FakeVC &vc, StripeSM *stripe)
{
  init_writer(vc, stripe);
  vc.f.use_first_key = 1;
  vc.earliest_key    = vc.key;
  rand_CacheKey(&vc.first_key);
}

CacheKey const *
registered_key(FakeVC const &vc)
{
  if (vc.f.use_first_key) {
    return &vc.first_key;
  }
  return &vc.key;
}

} // namespace

class AggWriteErrorTest : public CacheInit
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* e ATS_UNUSED */) override
  {
    REQUIRE(CacheProcessor::IsCacheEnabled() == CacheInitState::INITIALIZED);
    REQUIRE(gnstripes >= 1);

    StripeSM *stripe = gstripes[0];
    MUTEX_TRY_LOCK(lock, stripe->mutex, this_ethread());
    if (!lock.is_locked()) {
      CONT_SCHED_LOCK_RETRY(this);
      return EVENT_DONE;
    }

    stripe->clear_dir();

    std::array<FakeVC, 3> writers;
    init_writer(writers[0], stripe);      // case 1 - Sits at write_pos, the start of the buffer.
    init_writer(writers[1], stripe);      // case 2 - Sits past write_pos, so its offset includes its position in the buffer.
    init_head_writer(writers[2], stripe); // case 3 - A head: registered under first_key, not its doc's key.
    // Below the high water mark and with no sync writer, aggWrite fills the buffer without starting the disk write.
    std::array<std::unique_ptr<StripeWrite>, 3> writes;
    int                                         agg_len = 0;
    for (std::size_t i = 0; i < writers.size(); ++i) {
      writes[i].reset(writers[i].make_write(stripe));
      REQUIRE(stripe->add_writer(writes[i].get()));
      REQUIRE(stripe->aggWrite(EVENT_CALL, writes[i].get()) == EVENT_RETURN);
      writes[i]->copy_to_write_buffer();
      agg_len += writes[i]->size;
    }
    REQUIRE(!stripe->is_io_in_progress());
    REQUIRE(stripe->get_agg_buf_pos() == agg_len);
    CHECK(stripe->is_position_published());

    // A writer inserts its entry as soon as its doc is in the buffer, before the disk write completes.
    std::array<FragmentRef, 3> refs;
    for (std::size_t i = 0; i < writers.size(); ++i) {
      refs[i]             = StripeEngine::ref_to(writes[i]->dir);
      CacheKey const &key = *registered_key(writers[i]);
      REQUIRE(stripe->shard.fragments->publish(key, {
                                                      {key, refs[i]}
      }) == PublishStatus::DONE);
    }

    int64_t used_before     = ts::Metrics::Gauge::load(cache_rsb.direntries_used);
    int64_t vol_used_before = ts::Metrics::Gauge::load(stripe->cache_vol->vol_rsb.direntries_used);

    stripe->io.aiocb.aio_fildes = stripe->fd;
    stripe->io.aiocb.aio_offset = stripe->directory.header->write_pos;
    stripe->io.aiocb.aio_nbytes = stripe->get_agg_buf_pos();
    stripe->io.aio_result       = -EIO;
    REQUIRE(!stripe->io.ok());
    stripe->aggWriteDone(AIO_EVENT_DONE, nullptr);

    CHECK(stripe->get_agg_buf_pos() == 0);
    // Writing goes back to where it was, so a reader without the lock must not take what comes next as written.
    CHECK(stripe->is_position_published());
    CHECK(ts::Metrics::Gauge::load(cache_rsb.direntries_used) == used_before - static_cast<int64_t>(writers.size()));
    CHECK(ts::Metrics::Gauge::load(stripe->cache_vol->vol_rsb.direntries_used) ==
          vol_used_before - static_cast<int64_t>(writers.size()));
    for (std::size_t i = 0; i < writers.size(); ++i) {
      CacheKey const &key = *registered_key(writers[i]);
      CHECK(stripe->shard.fragments->publish(key, {
                                                    {key, {}, refs[i], true}
      }) == PublishStatus::REFUSED);
    }

    stripe->agg_wrap();
    CHECK(stripe->is_position_published());

    stripe->clear_dir();

    test_done();
    delete this;

    return EVENT_DONE;
  }
};

TEST_CASE("aggWriteDone removes the entries of a failed aggregation write")
{
  init_cache(0);

  AggWriteErrorTest *init = new AggWriteErrorTest;

  this_ethread()->schedule_imm(init);
  this_thread()->execute();
}
