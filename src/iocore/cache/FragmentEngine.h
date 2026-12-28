/** @file

  The interface to what stores the fragments of objects.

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

#include "iocore/aio/AIO.h"
#include "iocore/cache/CacheDefs.h"
#include "iocore/eventsystem/IOBuffer.h"

#include <cstdint>
#include <initializer_list>

struct CacheAlternateVector;
class Continuation;

/** Names one stored version of a fragment. Only the engine that made it knows what is in it.

    If the engine moves the fragment then this no longer names it, which a FragmentMoveListener is told.
 */
struct FragmentRef {
  uint64_t words[2] = {0, 0};

  explicit
  operator bool() const
  {
    return (words[0] | words[1]) != 0;
  }
  bool operator==(FragmentRef const &) const = default;
};

/** What is in a stored fragment, however the engine keeps it.

    Others can have the same memory, so it must not be changed.
 */
struct Fragment {
  Ptr<IOBufferData> block{};    ///< Has the header and the data.
  CacheKey          object_key; ///< What the head of the object is stored by.
  CacheKey          key;        ///< Of the data. In a head this is not what it is stored by.
  CacheFragType     type          = CACHE_FRAG_TYPE_NONE;
  uint64_t          object_size   = 0; ///< Of the body that the data is from, as far as it was known.
  uint32_t          header_offset = 0; ///< In @c block.
  uint32_t          header_size   = 0; ///< Of the alternates, which are decoded, or of another header.
  uint32_t          data_offset   = 0; ///< In @c block.
  uint32_t          data_size     = 0;

  explicit
  operator bool() const
  {
    return static_cast<bool>(block);
  }

  char *
  header() const
  {
    return block->data() + header_offset;
  }

  char *
  data() const
  {
    return block->data() + data_offset;
  }

  /// Where the data ends in @c block.
  int64_t
  data_end() const
  {
    return static_cast<int64_t>(data_offset) + data_size;
  }

  /// Whether the data is all of the body.
  bool
  has_whole_body() const
  {
    return data_size == object_size;
  }

  /// A block with the data, which shares the memory.
  Ptr<IOBufferBlock>
  data_block() const
  {
    Ptr<IOBufferData> shared = block;
    return make_ptr(new_IOBufferBlock(shared, data_size, data_offset));
  }

  void
  clear()
  {
    *this = {};
  }

  /** Get the alternates, which are used in place.

      @param[out] alternates What they are added to.
      @param[in] owner Is kept for as long as they are used, if this is not @c nullptr. Otherwise the caller sees to that.
      @return Whether the header has nothing else.
   */
  bool load_alternates(CacheAlternateVector &alternates, RefCountObj *owner = nullptr) const;

  /** Decode the alternates in place, from what CacheAlternateVector::marshal() makes.

      @param[in] version Of the cache that they were stored by.
      @return @c false if they are corrupt.
   */
  bool decode_alternates(ts::VersionNumber const &version) const;
};

/// What a fragment is to its object.
enum class FragmentKind {
  HEAD,     ///< Has the alternates, and is stored by the key of the object.
  EARLIEST, ///< The first of a body that is not in the head. A read that finds it holds it.
  BODY,     ///< Any other.
};

enum class FragmentStatus {
  NONE,    ///< Not asked for yet.
  WAITING, ///< The engine will call the reader.
  FOUND,
  ABSENT,
  FAILED, ///< It is there but cannot be read.
};

/// A request for a fragment, and what came of it. It belongs to the reader, which must cancel it if it goes away before it is done.
struct FragmentRead {
  /// @name Asked by the reader
  /// @{
  CacheKey      key;
  FragmentKind  kind          = FragmentKind::HEAD;
  uint64_t      object_size   = 0;       ///< If it is known. Large objects are not kept in memory.
  bool          is_for_client = true;    ///< So it may be asked for again, and is worth keeping in memory.
  Continuation *reader        = nullptr; ///< Is sent @c FRAGMENT_EVENT_READ, unless it was done at once. The caller holds its lock.
  /// @}

  /// @name Answered by the engine
  /// @{
  FragmentStatus status = FragmentStatus::NONE;
  Fragment       found;
  FragmentRef    ref;
  bool           is_from_memory   = false;
  bool           was_compressed   = false; ///< In memory.
  bool           is_expiring      = false; ///< Would be lost soon, unless it is kept.
  bool           had_other_object = false; ///< If absent, whether something else had to be read to find that out.
  /// @}

  void *pending = nullptr; ///< For the engine, while it is waiting.

  bool
  is_waiting() const
  {
    return status == FragmentStatus::WAITING;
  }
};

enum class StoreStatus {
  NONE,    ///< Not asked for yet.
  WAITING, ///< The engine will call the writer.
  STORED,
  FAILED,
};

/** A request to store a fragment, and what came of it.

    It belongs to the writer, which must keep it, and all that it points to, as it is until it is done. It cannot be cancelled.
 */
struct FragmentWrite {
  /// @name Asked by the writer
  /// @{
  CacheKey                    object_key; ///< What the head of the object is stored by.
  CacheKey                    key;        ///< Of the data in the fragment. In a head this is not what it is stored by.
  FragmentKind                kind        = FragmentKind::HEAD;
  CacheFragType               type        = CACHE_FRAG_TYPE_NONE;
  CacheAlternateVector const *alternates  = nullptr; ///< For a head that has them, otherwise @c header is used.
  void const                 *header      = nullptr;
  uint32_t                    header_size = 0; ///< Of @c alternates or @c header.
  Ptr<IOBufferBlock>          data;
  int64_t                     data_offset = 0; ///< Where to start in @c data.
  uint32_t                    data_size   = 0;
  uint64_t                    object_size = 0;       ///< As far as it is known.
  uint32_t                    pin_time    = 0;       ///< How many seconds the object has to be kept for, or 0.
  bool                        is_urgent   = false;   ///< Goes before others that wait.
  bool                        is_synced   = false;   ///< Is not done until a crash could not lose it.
  bool                        has_readers = false;   ///< Someone waits for the data, so it is not refused for being too much.
  Continuation               *writer      = nullptr; ///< Is sent @c FRAGMENT_EVENT_STORED, unless it was done at once.
  /// @}

  /// @name Answered by the engine
  /// @{
  StoreStatus status = StoreStatus::NONE;
  FragmentRef ref;
  /// @}

  void *pending = nullptr; ///< For the engine, while it is waiting.

  /// Copy the header to @a to, which is aligned for a pointer and has room for @c header_size bytes.
  void copy_header(char *to) const;

  /// Copy the data to @a to, which has room for @c data_size bytes.
  void copy_data(char *to) const;
};

/** A walk over the heads that are stored, and the one it has come to.

    It belongs to the reader, which must cancel it if it goes away before the end.
 */
struct FragmentScan {
  Continuation *reader = nullptr; ///< Is sent @c FRAGMENT_EVENT_READ, unless the answer came at once. The caller holds its lock.

  /// @name Answered by the engine
  /// @{
  FragmentStatus status = FragmentStatus::NONE; ///< It is @c ABSENT after the last.
  CacheKey       key;                           ///< Of the object.
  FragmentRef    ref;
  Fragment       found; ///< Its data is not to be used, only the size of that.
  /// @}

  void *pending = nullptr; ///< For the engine, until the end.
};

constexpr int FRAGMENT_EVENT_READ   = AIO_EVENT_DONE;
constexpr int FRAGMENT_EVENT_STORED = AIO_EVENT_DONE;

/// How many bytes of data an engine takes in a fragment.
struct FragmentSizes {
  uint32_t target; ///< For all but the last of a body. It is not more than @c max.
  uint32_t max;
};

/// A change to what is found by a key.
struct FragmentChange {
  CacheKey    key;
  FragmentRef ref{};             ///< What is found from now on. If this is empty then nothing is.
  FragmentRef old{};             ///< What that replaces, if anything.
  bool        needs_old = false; ///< Whether to refuse if @c old is not there any more. Otherwise @c ref is added then.
};

enum class PublishStatus {
  DONE,
  BUSY,    ///< Nothing was changed. The caller has to ask again later.
  REFUSED, ///< Nothing was changed, as the old fragment of the first change is gone.
};

/** Is told when an engine moves the head of an object to keep it from being lost.

    A writer replaces the head that it read, so it has to know what that has become. Heads are all that is told, because nothing
    else is replaced.
 */
class FragmentMoveListener
{
public:
  virtual ~FragmentMoveListener() = default;

  /// What was @a from is now @a to, and is found there by @a key.
  virtual void head_moved(CacheKey const &key, FragmentRef from, FragmentRef to) = 0;

  /** What @a ref, which is or was a head of @a key, is after the moves that this was told of.

      An engine asks this when it makes a change, as the writer can have named the old head before that was moved.
   */
  virtual FragmentRef current(CacheKey const &key, FragmentRef ref) const = 0;
};

/** Stores fragments, each by a key.

    Writing takes two steps. A fragment is first stored, which gives a ref to it, and is found by a key only once it is
    published. So the head of an object changes in one step, and one fragment can be published for two keys.

    It knows nothing of the writers of an object or of what the alternates are for. So a reader that can also read from a writer
    looks for that first and only then here. A writer has to publish what it wrote before it leaves, so one or the other finds it.

    Callers need no lock other than their own, and must not have that of the open directory. An engine calls its listener with
    whatever it has locked, and the listener takes the lock of the open directory for that.
 */
class FragmentEngine
{
public:
  virtual ~FragmentEngine() = default;

  /** Look for a fragment only as far as that takes no time.

      @return @c false if that did not tell, and then read() may.
   */
  virtual bool try_read(FragmentRead &read) = 0;

  /** Look for a fragment.

      @return @c false if this will call the reader when it is done, and @c true if it is already.
   */
  virtual bool read(FragmentRead &read) = 0;

  /** Forget a read, whatever its status. The reader is not called.

      This ends the hold on an EARLIEST fragment that was found, if the reader has not taken that over.
   */
  virtual void cancel(FragmentRead &read) = 0;

  /// How many bytes it has room for, which decides its share of the objects. This does not change.
  virtual int64_t capacity() const = 0;

  /// How many bytes of that are used, as far as that takes no time to tell.
  virtual int64_t bytes_used() const = 0;

  /** Whether what it stores to is broken, so that objects have to go elsewhere.

      Once it is, it stays so. An engine that breaks later has to call CacheProcessor::engine_failed().
   */
  virtual bool has_failed() const = 0;

  /// Save what is to be there after a restart. Others can go on to call this, but what they change can be lost.
  virtual void close() = 0;

  /// Any fragment that is stored has to keep to these. They can change at any time.
  virtual FragmentSizes sizes() const = 0;

  /** Store a fragment. The caller holds the lock of the writer.

      @return @c false if this will call the writer when it is done, and @c true if it is already.
   */
  virtual bool store(FragmentWrite &write) = 0;

  /** Change what is found by some keys of an object, all in one step.

      This is done at once or not at all, so that the writer can leave after it.

      @param[in] object_key What the head of the object is found by.
      @param[in] changes Only the first can have @c needs_old.
   */
  virtual PublishStatus publish(CacheKey const &object_key, std::initializer_list<FragmentChange> changes) = 0;

  /// Whether so much waits to be stored that no more should be started. It can be out of date, and any lock can be held.
  virtual bool is_behind() const = 0;

  /** Remove a fragment, if @a ref is still what is stored for @a key.

      This can be done later, so use publish() if it has to be done before something else is.
   */
  virtual void remove(CacheKey const &key, FragmentRef ref) = 0;

  /// Whether anything could be found by @a key, as far as that takes no time to tell. If not then nothing is.
  virtual bool may_have(CacheKey const &key) = 0;

  /** Go on to the next head that has alternates.

      Each that is there all along is come to once, in any order. One that is stored or removed meanwhile may be or may not. The
      engine can leave out what it has not had the time to put in its final place.

      @return @c false if this will call the reader when it is done, and @c true if it is already.
   */
  virtual bool next(FragmentScan &scan) = 0;

  /// End a scan, whatever its status. The reader is not called.
  virtual void cancel(FragmentScan &scan) = 0;

  /// Store a fragment again if it would be lost soon. This can be done later.
  virtual void keep(FragmentRef ref) = 0;

  /// End the hold that finding an EARLIEST fragment gave. This can be done later.
  virtual void release(FragmentRef ref) = 0;

  /// Whether this thread has a lock of the engine. If so then no user of the cache can be called, who could wait for another.
  virtual bool is_locked_here() const = 0;
};
