/** @file

  Moves a fragment that would be overwritten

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
#include "StripeEngine.h"

#include "iocore/eventsystem/Continuation.h"

class StripeSM;

/** Moves a fragment of a stripe to where the stripe writes next, and has it found there.

    The first fragment of a body is not published where it now is until the others have been moved too, as a read would then
    start and not find them in time. Until then it is in the lookaside table of the stripe, with its evacuator, which counts
    what has been moved. Others are done at once.

    All of this is done with the stripe lock.
 */
class StripeEvacuator final : public Continuation
{
public:
  /** Make room for a fragment.

      @param[in] stripe Where it is, and stays.
      @param[in] from Its entry.
      @param[in] nbytes How much will be read to @c write.copy.
   */
  StripeEvacuator(StripeSM *stripe, Dir const &from, int nbytes);
  ~StripeEvacuator() override;

  Dir         from;         ///< Where the fragment is until it has been moved.
  CacheKey    earliest_key; ///< The first fragment of the same body, or zero for a head.
  StripeWrite write;        ///< Has the fragment, and where it is moved to.

private:
  /// The fragment is in the write buffer.
  int _copied(int event, void *data);
  /// The head of the object says how large the body is.
  int _head_read(int event, void *data);
  /// The size of the body, or -1 if @c _head does not have it.
  int64_t _body_size();

  StripeSM    *_stripe;
  FragmentRead _head;
  int64_t      _body_moved = 0; ///< How much of the body, for the first fragment of one.
  int64_t      _size       = 0; ///< Of the body, once it is known.
};
