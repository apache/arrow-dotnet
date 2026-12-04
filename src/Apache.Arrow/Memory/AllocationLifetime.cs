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

namespace Apache.Arrow.Memory
{
    /// <summary>
    /// Describes what happens to a block of memory if the <see cref="ArrowBuffer"/> that owns it
    /// is never disposed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The lifetime is stated by whoever creates the memory: by a <see cref="MemoryAllocator"/>
    /// through <see cref="MemoryAllocator.Lifetime"/>, or by the caller when wrapping memory with
    /// <see cref="ArrowBuffer(System.Buffers.IMemoryOwner{byte}, AllocationLifetime)"/>.
    /// </para>
    /// <para>
    /// It describes a correctness contract, not a performance strategy. Disposing a buffer is
    /// always at least as fast as not disposing it, whatever its lifetime.
    /// </para>
    /// <para>
    /// Whatever the lifetime, a span over a buffer must not be used after the buffer is disposed:
    /// disposal may free the memory or make it available for reuse. The values here describe only
    /// what happens to memory whose buffer is <em>never</em> disposed.
    /// </para>
    /// <para>
    /// Only <see cref="Finalized"/> causes Arrow to release memory from a finalizer. With the other
    /// lifetimes, Arrow releases memory only when the last buffer using it is disposed.
    /// </para>
    /// <para>
    /// The lifetime controls only Arrow's own finalizer, not any finalizer of the memory's owner.
    /// The guarantees of <see cref="GarbageCollected"/> and <see cref="CallerOwned"/> therefore hold
    /// only if neither the owner nor anything behind it frees or recycles the memory from a
    /// finalizer of its own. For example, memory from <see cref="NativeMemoryAllocator"/> is freed
    /// by its own finalizer once unreachable, so it is <see cref="Finalized"/> however it is wrapped.
    /// </para>
    /// </remarks>
    public enum AllocationLifetime
    {
        /// <summary>
        /// Not a valid lifetime. It is the default value of the enum, so that a lifetime is never
        /// chosen by accident; APIs that take a lifetime reject it.
        /// </summary>
        Unspecified = 0,

        /// <summary>
        /// The memory is reclaimed by the garbage collector, so disposal is optional. A span over
        /// memory that has not been released keeps it alive while the span is in use.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Use this for managed arrays, including arrays rented from a pool such as
        /// <see cref="System.Buffers.ArrayPool{T}"/> or <see cref="System.Buffers.MemoryPool{T}"/>.
        /// Arrow never releases this memory from a finalizer, so a pooled array whose buffer is
        /// never disposed is simply collected, rather than returned to the pool while a span might
        /// still be using it.
        /// </para>
        /// <para>
        /// Releasing pooled memory makes it available to later users, so a span used after the
        /// buffer is disposed can read or overwrite another buffer's data.
        /// </para>
        /// </remarks>
        GarbageCollected = 1,

        /// <summary>
        /// The memory is leaked unless its buffer is disposed. A span over it stays valid until
        /// disposal, and garbage collection never invalidates it.
        /// </summary>
        /// <remarks>
        /// Use this for native memory, or any other memory that must be explicitly released, when
        /// the caller takes responsibility for disposing every buffer. Arrow never releases this
        /// memory from a finalizer, so the owner's <c>Dispose</c> method is called only when the
        /// last buffer using the memory is disposed.
        /// </remarks>
        CallerOwned = 2,

        /// <summary>
        /// The memory is reclaimed by a finalizer, so disposal is optional. A span over the memory
        /// does not keep it alive, so it can be released while the span is still in use.
        /// </summary>
        /// <remarks>
        /// <para>
        /// This is the historical behaviour of every buffer, and of <see cref="NativeMemoryAllocator"/>.
        /// See https://github.com/apache/arrow-dotnet/issues/397.
        /// </para>
        /// <para>
        /// If no buffer using the memory is disposed, Arrow calls the owner's <c>Dispose</c> method
        /// from a finalizer, on the finalizer thread. Choose this only if that is safe, and if no
        /// code can still be reading the memory once its buffers are unreachable.
        /// </para>
        /// </remarks>
        Finalized = 3,
    }

    internal static class AllocationLifetimeValidation
    {
        public const string InvalidMessage = "The memory's lifetime must be GarbageCollected, CallerOwned or Finalized.";

        public static bool IsValid(AllocationLifetime lifetime) =>
            lifetime == AllocationLifetime.GarbageCollected ||
            lifetime == AllocationLifetime.CallerOwned ||
            lifetime == AllocationLifetime.Finalized;

        public static void ThrowIfInvalid(AllocationLifetime lifetime, string paramName)
        {
            if (!IsValid(lifetime))
            {
                throw new ArgumentOutOfRangeException(paramName, lifetime, InvalidMessage);
            }
        }
    }
}
