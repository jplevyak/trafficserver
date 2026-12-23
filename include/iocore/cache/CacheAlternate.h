/** @file

  The metadata of an alternate of a cached object, as the cache sees it.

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

#include "iocore/cache/CacheDefs.h"
#include "tscore/CryptoHash.h"
#include "tscore/Ptr.h"
#include "tscore/Version.h"
#include "tscore/ink_assert.h"

#include <cstdint>
#include <string>
#include <string_view>

/** What the cache needs to know about the metadata of an alternate.

    The cache keeps the alternates of an object together and stores their metadata, but does not know what the metadata
    says. The protocol that owns a fragment type implements this for it. The key, size and fragment offsets of an alternate
    belong to the cache; they are reached through the codec because the stored format keeps them inside the metadata.

    An @a alt argument is a handle this codec made with copy() or attach(), or that the protocol made itself.

    Implementations are stateless and are called from any thread.
 */
class CacheAlternateCodec
{
public:
  using FragOffset = uint64_t;

  virtual ~CacheAlternateCodec() = default;

  /// @name Lifetime
  /// @{
  virtual void *copy(void *alt) const    = 0; ///< A deep copy, owned by the caller until destroy().
  virtual void  destroy(void *alt) const = 0; ///< Free @a alt, or drop its hold on the buffer it is in.
  /// @}

  /// @name Fields that belong to the cache
  /// @{
  virtual CacheKey object_key(void *alt) const                       = 0; ///< The key of the alternate's first fragment.
  virtual void     set_object_key(void *alt, CacheKey const &) const = 0;
  virtual int64_t  object_size(void *alt) const                      = 0; ///< The length of the body in bytes.
  virtual void     set_object_size(void *alt, int64_t size) const    = 0;

  /// The offset of the first byte past each fragment but the last, or @c nullptr if there is one fragment.
  virtual FragOffset *frag_offsets(void *alt) const                     = 0;
  virtual int         frag_offset_count(void *alt) const                = 0;
  virtual void        push_frag_offset(void *alt, FragOffset) const     = 0;
  virtual void        copy_frag_offsets(void *to_alt, void *from) const = 0;
  /// @}

  /// @name Storage
  /// @{
  virtual int marshal_length(void *alt) const              = 0;
  virtual int marshal(void *alt, char *buf, int len) const = 0; ///< @return The number of bytes written to @a buf.

  /// The least a marshalled alternate can take. unmarshal() and attach() are not given less.
  virtual int min_marshal_length() const = 0;

  /** Convert a marshalled alternate, in place, to the form attach() takes. Converting it again does nothing.

      @param[in,out] buf The start of the alternate.
      @param[in] len The bytes left in the block of alternates.
      @param[in] version The cache version the alternate was written with.
      @param[in] block The buffer that holds @a buf.
      @return The length of the alternate, or -1 if it is corrupt.
   */
  virtual int unmarshal(char *buf, int len, ts::VersionNumber version, RefCountObj *block) const = 0;

  /** Get a handle to an unmarshalled alternate without copying it. Other threads may be reading the same buffer.

      @param[in] buf The start of the alternate.
      @param[in] len The bytes left in the block of alternates.
      @param[out] alt The handle, valid while the buffer is.
      @return The length of the alternate, or -1 if it is corrupt.
   */
  virtual int attach(char *buf, int len, void **alt) const = 0;
  /// @}

  /// @name Questions about the content
  /// @{
  virtual bool             is_size_consistent(void *alt, int64_t size) const = 0; ///< Whether a body of @a size fits the metadata.
  virtual std::string_view hostname(void *alt) const                         = 0; ///< The host the object's volume is chosen by.
  virtual std::string      describe(void *alt) const                         = 0; ///< A name for the object, for logs.
  virtual std::string      describe_block(char const *buf, int len) const    = 0; ///< The state of a corrupt block, for logs.
  /// @}
};

/** A handle to the metadata of an alternate.

    Copying this copies the handle and not what it refers to, and destroying it frees nothing: use copy() and destroy().
 */
class CacheAlternate
{
public:
  using FragOffset = CacheAlternateCodec::FragOffset;

  CacheAlternate() = default;
  CacheAlternate(CacheAlternateCodec const *codec, void *alt) : _alt(alt), _codec(codec) {}

  bool
  valid() const
  {
    return _alt != nullptr;
  }

  /// The handle, for the protocol that owns the codec.
  void *
  get() const
  {
    return _alt;
  }

  /// Whether both refer to the same metadata, not whether their metadata is equal.
  bool
  is_same(CacheAlternate const &that) const
  {
    return _alt == that._alt;
  }

  void
  clear()
  {
    _alt = nullptr;
  }

  void
  destroy()
  {
    if (_alt) {
      _codec->destroy(_alt);
    }
    clear();
  }

  /// A deep copy, which the caller must destroy().
  CacheAlternate
  copy() const
  {
    ink_assert(valid());
    return {_codec, _codec->copy(_alt)};
  }

  CacheKey
  object_key() const
  {
    return _codec->object_key(_alt);
  }

  void
  set_object_key(CacheKey const &key)
  {
    _codec->set_object_key(_alt, key);
  }

  int64_t
  object_size() const
  {
    return _codec->object_size(_alt);
  }

  void
  set_object_size(int64_t size)
  {
    _codec->set_object_size(_alt, size);
  }

  FragOffset *
  frag_offsets() const
  {
    return _alt ? _codec->frag_offsets(_alt) : nullptr;
  }

  int
  frag_offset_count() const
  {
    return _alt ? _codec->frag_offset_count(_alt) : 0;
  }

  void
  push_frag_offset(FragOffset offset)
  {
    _codec->push_frag_offset(_alt, offset);
  }

  void
  copy_frag_offsets_from(CacheAlternate const &that)
  {
    if (_alt && that._alt) {
      _codec->copy_frag_offsets(_alt, that._alt);
    }
  }

  int
  marshal_length() const
  {
    return _codec->marshal_length(_alt);
  }

  int
  marshal(char *buf, int len) const
  {
    return _codec->marshal(_alt, buf, len);
  }

  bool
  is_size_consistent(int64_t size) const
  {
    return _codec->is_size_consistent(_alt, size);
  }

  std::string_view
  hostname() const
  {
    return _codec->hostname(_alt);
  }

  std::string
  describe() const
  {
    return _codec->describe(_alt);
  }

private:
  // First, so that a protocol whose own handle type is one pointer can view this as that type. See http_info().
  void                      *_alt   = nullptr;
  CacheAlternateCodec const *_codec = nullptr;
};
