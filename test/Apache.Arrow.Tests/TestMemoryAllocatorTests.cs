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
using System.Threading.Tasks;
using Xunit;

namespace Apache.Arrow.Tests
{
    public class TestMemoryAllocatorTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ReportsOnlyOutstandingAllocations(bool captureStackTraces)
        {
            var allocator = new TestMemoryAllocator(captureStackTraces);
            using (var first = allocator.Allocate(17))
            using (var second = allocator.Allocate(23))
            {
                first.Dispose();
                Assert.Equal(1, allocator.Rented);
                var error = Assert.Throws<Xunit.Sdk.FailException>(allocator.AssertNoOutstandingAllocations);
                Assert.DoesNotContain("17 bytes requested", error.Message);
                Assert.Contains("23 bytes requested", error.Message);
                Assert.Equal(captureStackTraces, error.Message.Contains(nameof(ReportsOnlyOutstandingAllocations)));
            }

            allocator.AssertNoOutstandingAllocations();
        }

        [Fact]
        public void ConcurrentDisposalRemovesAnAllocationOnce()
        {
            var allocator = new TestMemoryAllocator();
            using (var owner = allocator.Allocate(16))
            {
                Parallel.Invoke(owner.Dispose, owner.Dispose);
                Assert.Throws<ObjectDisposedException>(() => owner.Memory);
                allocator.AssertNoOutstandingAllocations();
            }
        }

        [Fact]
        public void EmptyAllocationIsNotTracked()
        {
            var allocator = new TestMemoryAllocator();
            using (allocator.Allocate(0))
            {
                allocator.AssertNoOutstandingAllocations();
            }
        }
    }
}
