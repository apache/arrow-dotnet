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
using System.Threading;

namespace Apache.Arrow.Memory
{
    internal sealed class SharedMemoryHandle : IMemoryOwner<byte>
    {
        private SharedMemoryOwner _owner;
        private Memory<byte> _memory;
        private readonly int _start;
        // Kept apart from _memory, which is cleared on release, so a Retain that races with
        // release can't make a shorter slice.
        private readonly int _length;

        public SharedMemoryHandle(SharedMemoryOwner owner)
            : this(owner, 0, owner?.Memory.Length ?? 0)
        {
        }

        /// <summary>
        /// Creates a handle to a slice of the owner's memory. The handle holds a reference to all
        /// of it.
        /// </summary>
        public SharedMemoryHandle(SharedMemoryOwner owner, int start, int length)
        {
            _owner = owner ?? throw new ArgumentNullException(nameof(owner));
            _memory = owner.Memory.Slice(start, length);
            _start = start;
            _length = length;

            if (!owner.FinalizeWhenUnreachable)
            {
                // The memory's lifetime is not Finalized, so it opts out of release by collection:
                // see the finalizer below.
                GC.SuppressFinalize(this);
            }
        }

        public Memory<byte> Memory
        {
            get
            {
                if (_owner == null)
                {
                    ThrowDisposed();
                }
                return _memory;
            }
        }

        public SharedMemoryHandle Retain()
        {
            // Read the owner once, so a concurrent release can't make it null after the check.
            SharedMemoryOwner owner = _owner;
            if (owner == null)
            {
                ThrowDisposed();
            }
            return owner.Retain(_start, _length);
        }

        private static void ThrowDisposed() => throw new ObjectDisposedException(nameof(SharedMemoryHandle));

        public void Dispose()
        {
            Release();
            GC.SuppressFinalize(this);
        }

        // Releases memory whose buffers were never disposed, as Arrow always has. That lets the GC
        // decide when memory is freed or recycled, which can invalidate a span that is still in
        // use (https://github.com/apache/arrow-dotnet/issues/397), so memory whose lifetime is not
        // AllocationLifetime.Finalized opts out.
        ~SharedMemoryHandle()
        {
            Release();
        }

        private void Release()
        {
            // Copies of an ArrowBuffer share this handle, so it can be released from several
            // threads at once. Only the first release may give up the handle's reference.
            SharedMemoryOwner owner = Interlocked.Exchange(ref _owner, null);
            if (owner != null)
            {
                owner.Release();
                // Don't keep the memory reachable once it's released
                _memory = default;
            }
        }
    }
}
