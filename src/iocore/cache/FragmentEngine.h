/** @file

  The interface to what stores the fragments of objects.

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

#pragma once

#include "iocore/aio/AIO.h"
#include "iocore/cache/CacheDefs.h"
#include "iocore/eventsystem/IOBuffer.h"

#include <cstdint>

class Continuation;

/** Names one stored version of a fragment. Only the engine that made it knows what is in it.

    If the engine moves the fragment then this no longer names it.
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
  FragmentKind  kind        = FragmentKind::HEAD;
  uint64_t      object_size = 0;       ///< If it is known. Large objects are not kept in memory.
  Continuation *reader      = nullptr; ///< Is sent @c FRAGMENT_EVENT_READ, unless it was done at once. The caller holds its lock.
  /// @}

  /// @name Answered by the engine
  /// @{
  FragmentStatus    status = FragmentStatus::NONE;
  Ptr<IOBufferData> buf; ///< The Doc, with its alternates decoded. Others can have it too, so it must not be changed.
  FragmentRef       ref;
  bool              is_from_memory   = false;
  bool              was_compressed   = false; ///< In memory.
  bool              is_expiring      = false; ///< Would be lost soon, unless it is kept.
  bool              had_other_object = false; ///< If absent, whether something else had to be read to find that out.
  /// @}

  void *pending = nullptr; ///< For the engine, while it is waiting.

  bool
  is_waiting() const
  {
    return status == FragmentStatus::WAITING;
  }
};

constexpr int FRAGMENT_EVENT_READ = AIO_EVENT_DONE;

/** Stores fragments, each by a key.

    It knows nothing of the writers of an object or of what the alternates are for. So a reader that can also read from a writer
    looks for that first and only then here. A writer has to store what it wrote before it leaves, so one or the other finds it.

    None of these need a lock other than that of the reader.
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

  /// Remove a fragment, if @a ref is still what is stored for @a key. This can be done later.
  virtual void remove(CacheKey const &key, FragmentRef ref) = 0;

  /// Store a fragment again if it would be lost soon. This can be done later.
  virtual void keep(FragmentRef ref) = 0;

  /// End the hold that finding an EARLIEST fragment gave. This can be done later.
  virtual void release(FragmentRef ref) = 0;
};
