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
using System.Collections.Generic;
using Apache.Arrow.Types;

namespace Apache.Arrow
{
    /// <summary>
    /// A data structure to manage a list of primitive Array arrays logically as one large array
    /// </summary>
    public class ChunkedArray : IDisposable
    {
        private IList<IArrowArray> Arrays { get; }
        public IArrowType DataType { get; }
        public long Length { get; }
        public long NullCount { get; }
        private bool DisposeArrays { get; set; }

        public int ArrayCount
        {
            get => Arrays.Count;
        }

        public Array Array(int index) => Arrays[index] as Array;

        public IArrowArray ArrowArray(int index) => Arrays[index];

        public ChunkedArray(IList<Array> arrays)
            : this(Cast(arrays), disposeArrays: false)
        {
        }

        public ChunkedArray(IList<IArrowArray> arrays)
            : this(arrays, disposeArrays: false)
        {
        }

        public ChunkedArray(Array array)
            : this(new IArrowArray[] { array }, disposeArrays: false)
        {
        }

        private ChunkedArray(IList<IArrowArray> arrays, bool disposeArrays)
        {
            Arrays = arrays ?? throw new ArgumentNullException(nameof(arrays));
            if (arrays.Count < 1)
            {
                throw new ArgumentException($"Count must be at least 1. Got {arrays.Count} instead");
            }
            DataType = arrays[0].Data.DataType;
            foreach (IArrowArray array in arrays)
            {
                Length += array.Length;
                NullCount += array.NullCount;
            }
            DisposeArrays = disposeArrays;
        }

        /// <summary>
        /// Slices this chunked array without taking ownership of its memory. The result shares
        /// the original's buffers but does not keep them alive, so it is valid only until the
        /// original is disposed. Disposing the result does not release any memory.
        /// </summary>
        /// <remarks>
        /// To get a slice that remains valid after the original is disposed, use
        /// <see cref="SliceShared(long, long)"/> instead and dispose the slice when done.
        /// </remarks>
        public ChunkedArray Slice(long offset, long length)
        {
            if (offset >= Length)
            {
                throw new ArgumentException($"Offset {offset} cannot be greater than Length {Length} for ChunkedArray.Slice");
            }

            int curArrayIndex = 0;
            int numArrays = Arrays.Count;
            while (curArrayIndex < numArrays && offset >= Arrays[curArrayIndex].Length)
            {
                offset -= Arrays[curArrayIndex].Length;
                curArrayIndex++;
            }

            IList<IArrowArray> newArrays = new List<IArrowArray>();
            while (curArrayIndex < numArrays && length > 0)
            {
                newArrays.Add(ArrowArrayFactory.Slice(Arrays[curArrayIndex], (int)offset,
                              length > Arrays[curArrayIndex].Length ? Arrays[curArrayIndex].Length : (int)length));
                length -= Arrays[curArrayIndex].Length - offset;
                offset = 0;
                curArrayIndex++;
            }
            return new ChunkedArray(newArrays);
        }

        /// <summary>
        /// Slices this chunked array from <paramref name="offset"/> to the end without taking
        /// ownership of its memory. The result shares the original's buffers but does not keep
        /// them alive, so it is valid only until the original is disposed. Disposing the result
        /// does not release any memory.
        /// </summary>
        /// <remarks>
        /// To get a slice that remains valid after the original is disposed, use
        /// <see cref="SliceShared(long)"/> instead and dispose the slice when done.
        /// </remarks>
        public ChunkedArray Slice(long offset)
        {
            return Slice(offset, Length - offset);
        }

        /// <summary>
        /// Slice this chunked array with shared ownership. The returned slice keeps the
        /// underlying buffers alive via reference counting. The caller must dispose
        /// the returned chunked array when done.
        /// </summary>
        public ChunkedArray SliceShared(long offset, long length)
        {
            if (offset >= Length)
            {
                throw new ArgumentException($"Offset {offset} cannot be greater than Length {Length} for ChunkedArray.SliceShared");
            }

            int curArrayIndex = 0;
            int numArrays = Arrays.Count;
            while (curArrayIndex < numArrays && offset >= Arrays[curArrayIndex].Length)
            {
                offset -= Arrays[curArrayIndex].Length;
                curArrayIndex++;
            }

            IList<IArrowArray> newArrays = new List<IArrowArray>();
            while (curArrayIndex < numArrays && length > 0)
            {
                newArrays.Add(ArrowArrayFactory.SliceShared(Arrays[curArrayIndex], (int)offset,
                              length > Arrays[curArrayIndex].Length ? Arrays[curArrayIndex].Length : (int)length));
                length -= Arrays[curArrayIndex].Length - offset;
                offset = 0;
                curArrayIndex++;
            }
            return new ChunkedArray(newArrays, disposeArrays: true);
        }

        /// <summary>
        /// Slices this chunked array from <paramref name="offset"/> to the end with shared
        /// ownership. The result keeps the underlying buffers alive via reference counting, so
        /// it remains valid after the original is disposed. The caller must dispose the
        /// returned chunked array when done.
        /// </summary>
        public ChunkedArray SliceShared(long offset)
        {
            return SliceShared(offset, Length - offset);
        }

        public void Dispose()
        {
            if (DisposeArrays)
            {
                DisposeArrays = false;
                foreach (IArrowArray array in Arrays)
                {
                    array.Dispose();
                }
            }
        }

        public override string ToString() => $"{nameof(ChunkedArray)}: Length={Length}, DataType={DataType.Name}";

        private static IArrowArray[] Cast(IList<Array> arrays)
        {
            IArrowArray[] arrowArrays = new IArrowArray[arrays.Count];
            for (int i = 0; i < arrays.Count; i++)
            {
                arrowArrays[i] = arrays[i];
            }
            return arrowArrays;
        }

        // TODO: Flatten for Structs
    }
}
