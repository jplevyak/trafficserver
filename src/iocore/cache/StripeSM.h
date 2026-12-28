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

#pragma once

#include "P_CacheDir.h"
#include "P_CacheDisk.h"
#include "AggregateWriteBuffer.h"
#include "CacheShard.h"
#include "PreservationTable.h"
#include "Stripe.h"
#include "StripeEngine.h"

#include "iocore/eventsystem/EThread.h"

#include "tscore/CryptoHash.h"
#include "tscore/List.h"

#include <atomic>
#include <vector>

// Stripe
#define STRIPE_MAGIC                 0xF1D0F00D
#define START_BLOCKS                 16 // 8k, STORE_BLOCK_SIZE
#define START_POS                    ((off_t)START_BLOCKS * CACHE_BLOCK_SIZE)
#define MAX_FRAG_SIZE                (AGG_SIZE - sizeof(Doc)) // true max
#define LEAVE_FREE                   DEFAULT_MAX_BUFFER_SIZE
#define STRIPE_HASH_TABLE_SIZE       32707
#define STRIPE_HASH_EMPTY            0xFFFF
#define STRIPE_HASH_ALLOC_SIZE       (8 * 1024 * 1024) // one chance per this unit
#define LOOKASIDE_SIZE               256
#define AUTO_SIZE_RAM_CACHE          -1       // 1-1 with directory size
#define DEFAULT_TARGET_FRAGMENT_SIZE 1048576; // 1MB. Note: Should not exclude sizeof(Doc)
#define STORE_BLOCKS_PER_STRIPE      (STRIPE_BLOCK_SIZE / STORE_BLOCK_SIZE)

// Documents

struct Cache;
struct StripeInitInfo;
class StripeEvacuator;

/**
  @class StripeSM

  @startuml
  hide empty description

  [*] --> aggWrite : Constructor

  note right of aggWrite
    Can be called:
    1. As handler (event system)
    2. Directly from StripeWrite::start
    3. Directly from CacheSync::mainEvent
    4. Directly from aggWriteDone
  end note

  aggWrite --> aggWriteDone

  note bottom of aggWriteDone
    calls aggWrite() directly
    without changing state
  end note

  aggWrite --> evacuateDocReadDone : evac_range()

  note bottom of evacuateDocReadDone
    does what aggWrite() does
    without changing state
  end note

  aggWrite --> handle_header_read  : init(false)
  aggWrite --> handle_dir_clear : init(true)

  handle_header_read --> handle_dir_read
  handle_header_read --> handle_dir_clear : clear_dir_aio()

  handle_dir_read --> handle_recover_from_data : recover_data()
  handle_dir_read --> handle_dir_clear : clear_dir_aio()

  handle_recover_from_data --> handle_recover_write_dir
  handle_recover_from_data --> handle_dir_clear : clear_dir_aio()

  handle_recover_write_dir --> dir_init_done

  handle_dir_clear --> dir_init_done

  dir_init_done--> aggWrite

  @enduml
 */
class StripeSM : public Continuation, public Stripe
{
public:
  int fd{-1};

  // In CACHE_BLOCK_SIZE units, like the directory offsets it is compared with. Not an int: on
  // a stripe of a few TiB this exceeds INT_MAX.
  off_t hit_evacuate_window{};

  off_t       recover_pos      = 0;
  off_t       prev_recover_pos = 0;
  AIOCallback io;

  Queue<StripeWrite, Continuation::Link_link> sync;

  Event *trigger = nullptr;

  CacheDisk *disk{};

  CacheShard           shard{disk->path, fd}; ///< Has the objects that are stored here.
  StripeEngine         stripe_engine{this, &shard.open_dir};
  DLL<EvacuationBlock> lookaside[LOOKASIDE_SIZE];
  StripeEvacuator     *doc_evacuator = nullptr; ///< For the fragment that is being read so that it can be moved.

  StripeInitInfo *init_info = nullptr;

  Cache     *cache                = nullptr;
  uint32_t   last_sync_serial     = 0;
  uint32_t   last_write_serial    = 0;
  bool       recover_wrapped      = false;
  bool       dir_sync_waiting     = false;
  bool       dir_sync_in_progress = false;
  CacheSync *waiting_dir_sync     = nullptr;
  bool       writing_end_marker   = false;

  CacheKey          first_fragment_key;
  int64_t           first_fragment_offset = 0;
  Ptr<IOBufferData> first_fragment_data;

  void cancel_trigger();

  int recover_data();

  /// Make this, and the objects in it, part of a volume.
  void
  set_cache_vol(CacheVol *vol)
  {
    cache_vol       = vol;
    shard.cache_vol = vol;
  }

  /** Look for a directory entry without the stripe lock.

      @param[in] key What to look for.
      @param[out] entry If one is found, a copy of the first that could be for @a key, which is valid. As with any entry, the
      document can be for another key.
      @return This was so at some time during the call.
   */
  Presence find_entry(const CacheKey *key, Dir *entry) const;

  int clear_dir_aio();
  int clear_dir();

  int init(bool clear);

  int handle_dir_clear(int event, void *data);
  int handle_dir_read(int event, void *data);
  int handle_recover_from_data(int event, void *data);
  int handle_recover_write_dir(int event, void *data);
  int handle_header_read(int event, void *data);

  int dir_init_done(int event, void *data);

  int  is_io_in_progress() const;
  void set_io_not_in_progress();

  /** Handle the end of a disk write, and put what waited for that in the write buffer.

      The caller should not have the stripe lock. This takes it, but not to copy what is written: with a disk write done there can
      be a lot of that.
   */
  int aggWriteDone(int event, Event *e);

  /// Documents that have space in the write buffer, and are to be copied there once the stripe lock is given back.
  struct Copies {
    Queue<StripeWrite, Continuation::Link_link> writes; ///< Have to be called after that.
    std::vector<AggregateWriteBuffer::Move>     moves;  ///< Are in the directory already.
  };

  /// Copy the documents, and call their writers. Best done without the stripe lock.
  void finish_copies(Copies &copies);

  /** Make space for what is queued in the write buffer, and write that to disk if there is enough.

      @param[in] event If this is @c EVENT_CALL then the write in @a data is not sent an event when it is copied.
      @param[in] data The StripeWrite, if @a event is @c EVENT_CALL. Otherwise it is not used.
      @return @c EVENT_RETURN if the write in @a data has space. The caller has to copy it once it has given back the lock.
   */
  int aggWrite(int event, void *data);

  /**
   * Copies pending fragments into the aggregate write buffer.
   *
   * Pending write data will only be copied while space remains in the aggregate
   * write buffer. The copy will stop at the first pending write that does
   * not fit in the remaining space. Note that the total size of each pending
   * write must not be greater than the total aggregate write buffer size.
   *
   * Most are not copied by this, which then only makes the space. See
   * StripeWrite::copy_to_write_buffer().
   *
   * After each fragment is successfully copied, it will receive
   * mutually-exclusive post-handling based on its type:
   *
   *     - sync: inserted into sync queue
   *     - evacuator: handler invoked, and inserted into copies
   *     - otherwise: inserted into copies for handler to be scheduled later
   *
   * @param copies Out parameter; what finish_copies() has to be called for.
   * @see aggWrite
   */
  void aggregate_pending_writes(Copies &copies);
  void agg_wrap();

  /** Tell that a document has been copied to the space that it has in the write buffer.

      If the buffer was only waiting for this then its disk write is started. Needs no lock.
   */
  void finish_copy();

  /** Move the fragment that was read for @c doc_evacuator, or drop it if it need not be kept any more. Then go on with the
      disk write that waited for it.

      @param[out] copies What finish_copies() has to be called for.
   */
  void evacuateDocReadDone(Copies &copies);

  int evac_range(off_t start, off_t end, int evac_phase);

  /**
   * Recompute the hit evacuate window after a config change.
   */
  void recompute_hit_evacuate_window();
  int  within_hit_evacuate_window(Dir const *dir) const;
  /// The same, for a write position that was read earlier.
  int within_hit_evacuate_window(Dir const *dir, off_t write_pos) const;

  /**
   * StripeSM constructor.
   *
   * @param disk: The disk object to associate with this stripe.
   * The disk path must be non-null.
   * @param blocks: Number of blocks. Must be at least 10.
   * @param dir_skip: Offset into the disk at which to start the stripe.
   * If this value is less than START_POS, START_POS will be used instead.
   * @param avg_obj_size: Optional average object size. If not provided, use default
   * from proxy.config.cache.min_average_object_size.
   * @param fragment_size: Optional fragment size. If not provided, use default
   * from proxy.config.cache.target_fragment_size.
   *
   * @see START_POS
   */
  StripeSM(CacheDisk *disk, off_t blocks, off_t dir_skip, int avg_obj_size = -1, int fragment_size = -1);

  Queue<StripeWrite, Continuation::Link_link> &get_pending_writers();

  /**
   * Add a fragment waiting to be written to this stripe.
   *
   * If it is urgent, it will be queued before any regular writes.
   *
   * This operation may fail for any one of the following reasons:
   *   - The write would overflow the internal aggregation buffer.
   *   - Adding a Doc to the header would exceed the maximum fragment size.
   *   - The fragment has data but no readers, and the writes waiting to be
   *       aggregated exceed the maximum backlog plus the space in the
   *       aggregatation buffer.
   *
   * @param write: The fragment, which is not from an evacuator.
   * @return: Returns true if the operation was successfull, otherwise false.
   */
  bool add_writer(StripeWrite *write);

  /** The first half of add_writer(), which needs no lock.

      A fragment that waits for the lock takes up memory just as one in the queue does, so it is part of the backlog.

      @return @c false if add_writer() would fail. Otherwise the caller must queue_writer() it.
   */
  bool reserve_backlog(StripeWrite const &write);

  /// The second half of add_writer().
  void queue_writer(StripeWrite *write);

  /**
   * Sync the stripe meta data to memory for shutdown.
   *
   * This method MUST NOT be called during regular operation. The stripe
   * will be locked for this operation, and will not be unlocked afterwards.
   *
   * The aggregate write buffer will be flushed before copying the stripe to
   * disk. Pending writes will be ignored.
   *
   * @param shutdown_thread The EThread to lock the stripe on.
   */
  void shutdown(EThread *shutdown_thread);

  /// How much waits to be copied to the write buffer.
  int
  get_bytes_pending_aggregation() const
  {
    return this->_write_buffer.get_bytes_pending_aggregation();
  }

  bool
  evac_bucket_valid(off_t bucket) const
  {
    return this->_preserved_dirs.evac_bucket_valid(bucket);
  }

  DLL<EvacuationBlock> &
  get_evac_bucket(off_t bucket)
  {
    return this->_preserved_dirs.evacuate[bucket];
  }

  void
  force_evacuate_head(Dir const *evac_dir, int pinned)
  {
    return this->_preserved_dirs.force_evacuate_head(evac_dir, pinned);
  }

  PreservationTable &
  get_preserved_dirs()
  {
    return this->_preserved_dirs;
  }

private:
  mutable PreservationTable _preserved_dirs;

  /// @internal Whether the directory read from disk has the stripe magic, a supported version, and write positions in the stripe.
  bool _dir_header_is_valid() const;
  /// @internal Clears each directory segment that recovery cannot use safely.
  void _clear_corrupt_dir_segments();

  /// Calls aggWrite() for a buffer that no copy is missing from any more, as soon as the stripe lock can be had.
  struct WriteStarter : public Continuation {
    explicit WriteStarter(StripeSM *stripe);

    int start(int event, void *data);

  private:
    StripeSM *_stripe;
  };

  /// Is told of the end of a disk write in place of the stripe, as that would be called with the stripe lock.
  struct WriteFinisher : public Continuation {
    explicit WriteFinisher(StripeSM *stripe);

    int finish(int event, void *data);

  private:
    StripeSM *_stripe;
  };

  /// Is told of the end of a disk read for an evacuator, for the same reason.
  struct EvacuationReader : public Continuation {
    explicit EvacuationReader(StripeSM *stripe);

    int finish(int event, void *data);

  private:
    StripeSM *_stripe;
  };

  WriteStarter      _write_starter{this};
  WriteFinisher     _write_finisher{this};
  EvacuationReader  _evacuation_reader{this};
  std::atomic<int>  _unfinished_copies{0};    ///< Documents that have yet to be copied. Added to with the lock.
  std::atomic<int>  _unfinished_moves{0};     ///< Those of them that can be found in the directory.
  std::atomic<bool> _is_write_waiting{false}; ///< Whether the last copy to finish has to start the disk write.

  /// Whether the write buffer can not go to disk yet. If so then _is_last_copy() is true for the one that has to see to it.
  bool _must_wait_for_copies();
  /// Counts a copy that is done. Returns whether the disk write waited for just that, so that the caller has to start it.
  bool _is_last_copy();
  /** The part of aggWrite() that needs the stripe lock.

      @param[out] copies What finish_copies() has to be called for.
   */
  void _fill_and_write(Copies &copies);
  /// The part of aggWriteDone() that comes before the next write.
  void _finish_write();

  void _queue_evacuator(StripeEvacuator *evacuator);
  int  _agg_copy(StripeWrite *write, Copies &copies);
  int  _copy_writer_to_aggregation(StripeWrite *write);
  int  _copy_evacuator_to_aggregation(StripeWrite *write, Copies &copies);
};

// Global Data

extern StripeSM                          **gstripes;
extern std::atomic<int>                    gnstripes;
extern ClassAllocator<OpenDirEntry, false> openDirEntryAllocator;
extern unsigned short                     *vol_hash_table;

// inline Functions

inline void
StripeSM::cancel_trigger()
{
  if (trigger) {
    trigger->cancel_action();
    trigger = nullptr;
  }
}

inline Presence
StripeSM::find_entry(const CacheKey *key, Dir *entry) const
{
  std::atomic<uint32_t> const &version = directory.versions[key->slice32(0) % directory.segments].value;
  uint32_t const               before  = version.load(std::memory_order_acquire);
  if ((before & 1) != 0) {
    return Presence::UNKNOWN;
  }
  Presence found = directory.find_first(key, entry);
  // A stale entry can have a good one after it, so that is not looked into here.
  if (found == Presence::FOUND && !this->published_position().is_sure_of(*entry)) {
    found = Presence::UNKNOWN;
  }
  return version.load(std::memory_order_relaxed) == before ? found : Presence::UNKNOWN;
}

inline int
StripeSM::is_io_in_progress() const
{
  return io.aiocb.aio_fildes != AIO_NOT_IN_PROGRESS;
}

inline void
StripeSM::set_io_not_in_progress()
{
  io.aiocb.aio_fildes = AIO_NOT_IN_PROGRESS;
}

inline Queue<StripeWrite, Continuation::Link_link> &
StripeSM::get_pending_writers()
{
  return this->_write_buffer.get_pending_writers();
}

inline int
StripeSM::within_hit_evacuate_window(Dir const *xdir) const
{
  return this->within_hit_evacuate_window(xdir, directory.header->write_pos);
}

inline int
StripeSM::within_hit_evacuate_window(Dir const *xdir, off_t write_pos) const
{
  off_t oft          = dir_offset(xdir) - 1;
  off_t write_off    = (write_pos + AGG_SIZE - start) / CACHE_BLOCK_SIZE;
  off_t delta        = oft - write_off;
  off_t data_cblocks = data_blocks * (STORE_BLOCK_SIZE / CACHE_BLOCK_SIZE);

  if (delta >= 0) {
    return delta < hit_evacuate_window;
  } else {
    return -delta > (data_cblocks - hit_evacuate_window) && -delta < data_cblocks;
  }
}
