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
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;

namespace Apache.Arrow
{
    public partial class RecordBatch : IArrowRecord
    {
        public Schema Schema { get; }
        public int ColumnCount => _arrays.Count;
        /// <summary>
        /// Gets the batch's columns.
        /// </summary>
        /// <remarks>
        /// The returned arrays belong to this record batch: don't dispose them, because that
        /// releases memory this record batch still uses. They remain valid only until this record
        /// batch is disposed. To keep an array longer, use
        /// <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the result when
        /// done.
        /// </remarks>
        public IEnumerable<IArrowArray> Arrays => _arrays;
        public int Length { get; }

        internal IReadOnlyList<IArrowArray> ArrayList => _arrays;

        private readonly IMemoryOwner<byte> _memoryOwner;
        private readonly List<IArrowArray> _arrays;

        /// <summary>
        /// Gets the column at index <paramref name="i"/>.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this record batch: don't dispose it, because that releases
        /// memory this record batch still uses. It remains valid only until this record batch is
        /// disposed. To keep it longer, use
        /// <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the result when
        /// done.
        /// </remarks>
        public IArrowArray Column(int i)
        {
            return _arrays[i];
        }

        /// <summary>
        /// Gets the column with the given name.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this record batch: don't dispose it, because that releases
        /// memory this record batch still uses. It remains valid only until this record batch is
        /// disposed. To keep it longer, use
        /// <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the result when
        /// done.
        /// </remarks>
        public IArrowArray Column(string columnName)
        {
            return Column(columnName, null);
        }

        /// <summary>
        /// Gets the column with the given name, compared using <paramref name="comparer"/>.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this record batch: don't dispose it, because that releases
        /// memory this record batch still uses. It remains valid only until this record batch is
        /// disposed. To keep it longer, use
        /// <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the result when
        /// done.
        /// </remarks>
        public IArrowArray Column(string columnName, IEqualityComparer<string> comparer)
        {
            int fieldIndex = Schema.GetFieldIndex(columnName, comparer);
            return _arrays[fieldIndex];
        }

        public void Dispose()
        {
            Dispose(disposing: true);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (disposing)
            {
                _memoryOwner?.Dispose();

                foreach (IArrowArray array in _arrays)
                {
                    array.Dispose();
                }
            }
        }

        /// <summary>
        /// Creates a record batch from column arrays.
        /// </summary>
        /// <remarks>
        /// The new record batch takes ownership of the arrays in <paramref name="data"/> without
        /// adding references to them. Disposing the new record batch releases their memory, and
        /// disposing an input array releases memory the new record batch still uses. To keep using
        /// an input array independently, pass
        /// <c>ArrowArrayFactory.BuildArray(input.Data.Retain())</c> instead.
        /// </remarks>
        public RecordBatch(Schema schema, IEnumerable<IArrowArray> data, int length)
        {
            if (length < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(length));
            }

            _arrays = data?.ToList() ?? throw new ArgumentNullException(nameof(data));

            Schema = schema ?? throw new ArgumentNullException(nameof(schema));
            Length = length;
        }

        internal RecordBatch(Schema schema, IMemoryOwner<byte> memoryOwner, List<IArrowArray> arrays, int length)
        {
            Debug.Assert(schema != null);
            Debug.Assert(arrays != null);
            Debug.Assert(length >= 0);

            _memoryOwner = memoryOwner;
            _arrays = arrays;
            Schema = schema;
            Length = length;
        }

        public RecordBatch Clone(MemoryAllocator allocator = default)
        {
            IEnumerable<IArrowArray> arrays = _arrays.Select(array => ArrowArrayFactory.BuildArray(array.Data.Clone(allocator)));
            return new RecordBatch(Schema, arrays, Length);
        }

        /// <summary>
        /// Slices this record batch without taking ownership of its memory. The result shares
        /// the original's buffers but does not keep them alive, so it is valid only until the
        /// original is disposed. Disposing the result can release those shared buffers, which
        /// also invalidates the original.
        /// </summary>
        /// <remarks>
        /// To get a slice that remains valid after the original is disposed, use
        /// <see cref="SliceShared(int, int)"/> instead and dispose the slice when done.
        /// </remarks>
        public RecordBatch Slice(int offset, int length)
        {
            if (offset > Length)
            {
                throw new ArgumentException($"Offset {offset} cannot be greater than Length {Length} for RecordBatch.Slice");
            }

            length = Math.Min(Length - offset, length);
            return new RecordBatch(Schema, _arrays.Select(a => ArrowArrayFactory.Slice(a, offset, length)), length);
        }

        /// <summary>
        /// Slices this record batch with shared ownership. The result keeps the underlying
        /// buffers alive via reference counting, so it remains valid after the original is
        /// disposed. The caller must dispose the returned record batch when done.
        /// </summary>
        public RecordBatch SliceShared(int offset, int length)
        {
            if (offset > Length)
            {
                throw new ArgumentException($"Offset {offset} cannot be greater than Length {Length} for RecordBatch.SliceShared");
            }

            length = Math.Min(Length - offset, length);
            return new RecordBatch(Schema, _arrays.Select(a => ArrowArrayFactory.SliceShared(a, offset, length)), length);
        }

        public void Accept(IArrowArrayVisitor visitor)
        {
            switch (visitor)
            {
                case IArrowArrayVisitor<RecordBatch> recordBatchVisitor:
                    recordBatchVisitor.Visit(this);
                    break;
                case IArrowArrayVisitor<IArrowRecord> arrowStructVisitor:
                    arrowStructVisitor.Visit(this);
                    break;
                default:
                    visitor.Visit(this);
                    break;
            }
        }

        public override string ToString() => $"{nameof(RecordBatch)}: {ColumnCount} columns by {Length} rows";

        IRecordType IArrowRecord.Schema => this.Schema;
        int IArrowArray.NullCount => 0;
        int IArrowArray.Offset => 0;
        ArrayData IArrowArray.Data => throw new NotSupportedException("Unable to get data for RecordBatch");

        bool IArrowArray.IsNull(int index) => false;
        bool IArrowArray.IsValid(int index) => true;
    }
}
