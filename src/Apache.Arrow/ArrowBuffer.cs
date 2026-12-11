// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using Apache.Arrow.Memory;

namespace Apache.Arrow
{
    public readonly partial struct ArrowBuffer : IEquatable<ArrowBuffer>, IDisposable
    {
        private readonly SharedMemoryHandle _handle;
        private readonly ReadOnlyMemory<byte> _memory;

        public static ArrowBuffer Empty { get; } = new ArrowBuffer(Memory<byte>.Empty);

        public ArrowBuffer(ReadOnlyMemory<byte> data)
        {
            _handle = null;
            _memory = data;
        }

        // Not used by Arrow itself: internal callers state a lifetime explicitly. It is kept because
        // applications call it through reflection, from before the public constructor below existed;
        // it keeps the behaviour it always had.
        internal ArrowBuffer(IMemoryOwner<byte> memoryOwner)
            : this(memoryOwner, AllocationLifetime.Finalized)
        {
        }

        /// <summary>
        /// Creates a buffer that takes ownership of <paramref name="memoryOwner"/>, without copying
        /// its memory.
        /// </summary>
        /// <param name="memoryOwner">
        /// The owner of the buffer's memory. Its <see cref="IMemoryOwner{T}.Memory"/> must not change
        /// while the buffer uses it, and the contents must not be modified once arrays use them.
        /// </param>
        /// <param name="lifetime">
        /// What happens to the memory if the buffer is never disposed. With
        /// <see cref="AllocationLifetime.Finalized"/>, the owner is disposed from a finalizer, on the
        /// finalizer thread; with any other lifetime, it is disposed only when the buffer is. See
        /// <see cref="AllocationLifetime"/>.
        /// </param>
        /// <remarks>
        /// <para>
        /// The buffer and every buffer created from it with <see cref="Retain"/> share the memory.
        /// The owner is disposed when the last of them is disposed. Because <see cref="ArrowBuffer"/>
        /// is a struct, copies of it share a single reference, so dispose only one of them.
        /// </para>
        /// <para>
        /// Arrow recommends aligning buffers to 64 bytes, and some consumers of the C Data
        /// Interface rely on alignment. Aligning the memory is the caller's responsibility.
        /// </para>
        /// </remarks>
        /// <exception cref="ArgumentNullException"><paramref name="memoryOwner"/> is null.</exception>
        /// <exception cref="ArgumentOutOfRangeException">
        /// <paramref name="lifetime"/> is <see cref="AllocationLifetime.Unspecified"/> or not defined.
        /// </exception>
        public ArrowBuffer(IMemoryOwner<byte> memoryOwner, AllocationLifetime lifetime)
        {
            if (memoryOwner == null)
            {
                throw new ArgumentNullException(nameof(memoryOwner));
            }

            AllocationLifetimeValidation.ThrowIfInvalid(lifetime, nameof(lifetime));

            _handle = new SharedMemoryHandle(new SharedMemoryOwner(memoryOwner,
                finalizeWhenUnreachable: lifetime == AllocationLifetime.Finalized));
            _memory = Memory<byte>.Empty;
        }

        internal ArrowBuffer(SharedMemoryHandle handle)
        {
            _handle = handle;
            _memory = Memory<byte>.Empty;
        }

        public ReadOnlyMemory<byte> Memory =>
            _handle != null ? _handle.Memory : _memory;

        public bool IsEmpty => Memory.IsEmpty;

        public int Length => Memory.Length;

        /// <summary>
        /// Gets a read-only span over the buffer contents.
        /// </summary>
        /// <remarks>
        /// CAUTION: The returned ReadOnlySpan points directly to memory managed by this ArrowBuffer.
        /// Ensure the ArrowBuffer instance remains rooted and undisposed while using this span to prevent use-after-free.
        /// </remarks>
        public ReadOnlySpan<byte> Span
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => Memory.Span;
        }

        /// <summary>
        /// Adds another reference to the memory used by this buffer. Allows a single buffer
        /// to be shared by multiple arrays.
        /// </summary>
        public ArrowBuffer Retain()
        {
            if (_handle != null)
            {
                return new ArrowBuffer(_handle.Retain());
            }

            return new ArrowBuffer(_memory);
        }

        public ArrowBuffer Clone(MemoryAllocator allocator = default)
        {
            if (Span.Length == 0)
            {
                return Empty;
            }

            using Builder<byte> builder = new Builder<byte>(Span.Length, allocator);
            ArrowBuffer clone = builder.Append(Span).Build(allocator);

            // Nothing else roots the handle while its memory is read through a span, so without
            // this a buffer that is otherwise unreachable could be finalized mid-copy.
            GC.KeepAlive(_handle);
            return clone;
        }

        public bool Equals(ArrowBuffer other)
        {
            bool equal = Span.SequenceEqual(other.Span);
            GC.KeepAlive(_handle);
            GC.KeepAlive(other._handle);
            return equal;
        }

        public void Dispose()
        {
            _handle?.Dispose();
        }

        internal bool TryExport(ExportedAllocationOwner newOwner, out IntPtr ptr)
        {
            if (IsEmpty)
            {
                ptr = IntPtr.Zero;
                return true;
            }

            if (_handle != null)
            {
                ptr = newOwner.Acquire(_handle.Retain());
                return true;
            }

            var pinHandle = _memory.Pin();
            ptr = newOwner.Reference(pinHandle);
            return true;
        }
    }
}
