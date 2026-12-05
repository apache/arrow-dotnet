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
using System.Runtime.CompilerServices;

namespace Apache.Arrow
{
    public abstract class Array : IArrowArray
    {
        /// <summary>
        /// Gets the array's data: its type, length, buffers and children.
        /// </summary>
        /// <remarks>
        /// The data belongs to the array: don't dispose it, because that releases memory the array
        /// still uses. To keep the data after the array is disposed, use
        /// <see cref="ArrayData.Retain"/> and dispose the result when done.
        /// </remarks>
        public ArrayData Data { get; }

        protected Array(ArrayData data)
        {
            Data = data ?? throw new ArgumentNullException(nameof(data));
        }

        public int Length => Data.Length;

        public int Offset => Data.Offset;

        public int NullCount => Data.GetNullCount();

        public ArrowBuffer NullBitmapBuffer => Data.Buffers[0];

        public virtual void Accept(IArrowArrayVisitor visitor)
        {
            Accept(this, visitor);
        }

        public bool IsValid(int index) =>
            NullCount == 0 || NullBitmapBuffer.IsEmpty || BitUtility.GetBit(NullBitmapBuffer.Span, index + Offset);

        public bool IsNull(int index) => !IsValid(index);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static void Accept<T>(T array, IArrowArrayVisitor visitor)
            where T : class, IArrowArray
        {
            switch (visitor)
            {
                case IArrowArrayVisitor<T> typedVisitor:
                    typedVisitor.Visit(array);
                    break;
                default:
                    visitor.Visit(array);
                    break;
            }
        }

        /// <summary>
        /// Slices this array without taking ownership of its memory. The result shares the
        /// original's buffers but does not keep them alive, so it is valid only until the
        /// original is disposed. Disposing the result can release those shared buffers, which
        /// also invalidates the original.
        /// </summary>
        /// <remarks>
        /// To get a slice that remains valid after the original is disposed, use
        /// <see cref="SliceShared(int, int)"/> instead and dispose the slice when done.
        /// </remarks>
        public Array Slice(int offset, int length)
        {
            return ArrowArrayFactory.Slice(this, offset, length) as Array;
        }

        /// <summary>
        /// Slice this array with shared ownership. The returned slice keeps the
        /// underlying buffers alive via reference counting. The caller must dispose
        /// the returned array when done.
        /// </summary>
        public Array SliceShared(int offset, int length)
        {
            return ArrowArrayFactory.SliceShared(this, offset, length) as Array;
        }

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (disposing)
            {
                Data.Dispose();
            }
        }
    }
}
