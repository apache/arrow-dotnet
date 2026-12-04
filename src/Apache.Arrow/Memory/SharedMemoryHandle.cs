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

        public SharedMemoryHandle(SharedMemoryOwner owner)
        {
            _owner = owner ?? throw new ArgumentNullException(nameof(owner));
        }

        public Memory<byte> Memory
        {
            get
            {
                // Read the owner once, so a concurrent release can't make it null after the check.
                SharedMemoryOwner owner = _owner;
                if (owner == null)
                {
                    ThrowDisposed();
                }
                return owner.Memory;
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
            return owner.Retain();
        }

        private static void ThrowDisposed() => throw new ObjectDisposedException(nameof(SharedMemoryHandle));

        public void Dispose()
        {
            Release();
            GC.SuppressFinalize(this);
        }

        ~SharedMemoryHandle()
        {
            Release();
        }

        private void Release()
        {
            // Copies of an ArrowBuffer share this handle, so it can be released from several
            // threads at once. Only the first release may give up the handle's reference.
            Interlocked.Exchange(ref _owner, null)?.Release();
        }
    }
}
