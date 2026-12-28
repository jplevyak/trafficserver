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
#include "AggregateWriteBuffer.h"
#include "tscore/ink_assert.h"

#include <algorithm>
#include <cstring>

AggregateWriteBuffer::Move
AggregateWriteBuffer::add(Ptr<IOBufferData> const &document, int approx_size)
{
  Move const &move   = this->_moves.emplace_back(this->_buffer + this->_buffer_pos, document);
  this->_buffer_pos += approx_size;
  this->add_bytes_pending_aggregation(-approx_size);
  return move;
}

void
AggregateWriteBuffer::Move::copy() const
{
  std::memcpy(this->to, this->document->data(), reinterpret_cast<Doc const *>(this->document->data())->len);
}

Doc *
AggregateWriteBuffer::emplace(int approx_size)
{
  Doc *result{new (this->_buffer + this->_buffer_pos) Doc};
  this->_buffer_pos += approx_size;
  this->add_bytes_pending_aggregation(-approx_size);
  return result;
}

bool
AggregateWriteBuffer::flush(int fd, off_t write_pos) const
{
  int r = pwrite(fd, this->_buffer, this->_buffer_pos, write_pos);
  if (r != this->_buffer_pos) {
    return false;
  }
  return true;
}

void
AggregateWriteBuffer::copy_from(char *dest, int offset, size_t nbytes) const
{
  ink_assert((offset + nbytes) <= static_cast<size_t>(this->_buffer_pos));
  char const *from = this->_buffer + offset;
  if (auto const move =
        std::find_if(this->_moves.begin(), this->_moves.end(), [from](Move const &move) { return move.to == from; });
      move != this->_moves.end()) {
    from   = move->document->data();
    nbytes = std::min(nbytes, static_cast<size_t>(move->document->block_size()));
  }
  memcpy(dest, from, nbytes);
}
