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
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using Apache.Arrow.Memory;
using Xunit;

namespace Apache.Arrow.Tests
{
    public class TestMemoryAllocator : MemoryAllocator
    {
        private readonly bool _captureStackTraces;
        private readonly ConcurrentDictionary<long, (int Length, string StackTrace)> _outstanding = new();
        private long _nextId;

        public TestMemoryAllocator(bool captureStackTraces = false)
        {
            _captureStackTraces = captureStackTraces;
        }

        // A finalizer must not be able to hide a missing Dispose from the test.
        public override AllocationLifetime Lifetime => AllocationLifetime.GarbageCollected;

        public int Rented => _outstanding.Count;

        public void AssertNoOutstandingAllocations()
        {
            if (!_outstanding.IsEmpty)
            {
                var details = _outstanding.Select(pair =>
                    $"#{pair.Key}: {pair.Value.Length} bytes requested{pair.Value.StackTrace}");
                Assert.Fail("Outstanding allocations:" + Environment.NewLine + string.Join(Environment.NewLine, details));
            }
        }

        protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
        {
            long id = Interlocked.Increment(ref _nextId);
            string stackTrace = _captureStackTraces ? Environment.NewLine + Environment.StackTrace : null;

            var mem = MemoryPool<byte>.Shared.Rent(length);
            bytesAllocated = mem.Memory.Length;
            _outstanding[id] = (length, stackTrace);
            return new TestMemoryOwner(mem, this, id);
        }

        private sealed class TestMemoryOwner : IMemoryOwner<byte>
        {
            private IMemoryOwner<byte> _inner;
            private readonly TestMemoryAllocator _allocator;
            private readonly long _id;

            public TestMemoryOwner(IMemoryOwner<byte> inner, TestMemoryAllocator allocator, long id)
            {
                _inner = inner;
                _allocator = allocator;
                _id = id;
            }

            public Memory<byte> Memory => (_inner ?? throw new ObjectDisposedException(nameof(TestMemoryOwner))).Memory;

            public void Dispose()
            {
                IMemoryOwner<byte> inner = Interlocked.Exchange(ref _inner, null);
                if (inner != null)
                {
                    inner.Dispose();
                    _allocator._outstanding.TryRemove(_id, out _);
                }
            }
        }
    }
}
