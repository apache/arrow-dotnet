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
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;

namespace Apache.Arrow.C
{
    public static class CArrowArrayExporter
    {
        /// <summary>
        /// Formerly-experimental feature to enable exporting managed memory to CArrowArray. Now obsolete.
        /// </summary>
        [Obsolete("EnableManagedMemoryExport is obsolete and ignored; managed memory export is now always enabled and this field will be removed in a future release.")]
        public static bool EnableManagedMemoryExport = false;

#if NET5_0_OR_GREATER
        private static unsafe delegate* unmanaged<CArrowArray*, void> ReleaseArrayPtr => &ReleaseArray;
#else
        internal unsafe delegate void ReleaseArrowArray(CArrowArray* cArray);
        private static unsafe readonly NativeDelegate<ReleaseArrowArray> s_releaseArray = new NativeDelegate<ReleaseArrowArray>(ReleaseArray);
        private static IntPtr ReleaseArrayPtr => s_releaseArray.Pointer;
#endif
        /// <summary>
        /// Export an <see cref="IArrowArray"/> to a <see cref="CArrowArray"/>. The exported array
        /// shares the underlying buffers via reference counting, so the original array remains valid
        /// after export.
        /// </summary>
        /// <param name="array">The array to export</param>
        /// <param name="cArray">An allocated but uninitialized CArrowArray pointer.</param>
        /// <example>
        /// <code>
        /// CArrowArray* exportPtr = CArrowArray.Create();
        /// CArrowArrayExporter.ExportArray(array, exportPtr);
        /// foreign_import_function(exportPtr);
        /// </code>
        /// </example>
        public static unsafe void ExportArray(IArrowArray array, CArrowArray* cArray)
        {
            if (array == null)
            {
                throw new ArgumentNullException(nameof(array));
            }
            if (cArray == null)
            {
                throw new ArgumentNullException(nameof(cArray));
            }

            ExportedAllocationOwner allocationOwner = new ExportedAllocationOwner();
            try
            {
                ConvertArray(allocationOwner, array.Data, cArray);
                SetReleaseOrUndo(allocationOwner, cArray);
                allocationOwner = null;
            }
            catch
            {
                // The struct may point to memory that is freed below: leave it released.
                *cArray = default;
                throw;
            }
            finally
            {
                allocationOwner?.Dispose();
            }
        }

        /// <summary>
        /// Export a <see cref="RecordBatch"/> to a <see cref="CArrowArray"/>. The exported record
        /// batch shares the underlying buffers via reference counting, so the original batch remains
        /// valid after export.
        /// </summary>
        /// <param name="batch">The record batch to export</param>
        /// <param name="cArray">An allocated but uninitialized CArrowArray pointer.</param>
        /// <example>
        /// <code>
        /// CArrowArray* exportPtr = CArrowArray.Create();
        /// CArrowArrayExporter.ExportRecordBatch(batch, exportPtr);
        /// foreign_import_function(exportPtr);
        /// </code>
        /// </example>
        public static unsafe void ExportRecordBatch(RecordBatch batch, CArrowArray* cArray)
        {
            ExportRecordBatch(batch, cArray, transferOwnership: false);
        }

        /// <summary>
        /// Export a <see cref="RecordBatch"/> to a <see cref="CArrowArray"/>. When
        /// <paramref name="transferOwnership"/> is true, the exported array takes over the caller's
        /// reference to <paramref name="batch"/> and disposes it when the array is released (or
        /// immediately if the export fails).
        /// </summary>
        internal static unsafe void ExportRecordBatch(RecordBatch batch, CArrowArray* cArray, bool transferOwnership)
        {
            if (batch == null)
            {
                throw new ArgumentNullException(nameof(batch));
            }
            if (cArray == null)
            {
                throw new ArgumentNullException(nameof(cArray));
            }
            if (cArray->release != default)
            {
                throw new ArgumentException("Cannot export array to a struct that is already initialized.", nameof(cArray));
            }

            ExportedAllocationOwner allocationOwner = new ExportedAllocationOwner();
            if (transferOwnership)
            {
                allocationOwner.TakeOwnership(batch);
            }
            try
            {
                ConvertRecordBatch(allocationOwner, batch, cArray);
                SetReleaseOrUndo(allocationOwner, cArray);
                allocationOwner = null;
            }
            catch
            {
                // The struct may point to memory that is freed below: leave it released.
                *cArray = default;
                throw;
            }
            finally
            {
                allocationOwner?.Dispose();
            }
        }

        private unsafe static void ConvertArray(ExportedAllocationOwner sharedOwner, ArrayData array, CArrowArray* cArray)
        {
            cArray->length = array.Length;
            cArray->offset = array.Offset;
            cArray->null_count = array.NullCount; // The C Data interface allows the null count to be -1
            // Set by SetRelease once the whole array has been converted
            cArray->release = default;
            cArray->private_data = null;

            cArray->n_buffers = array.Buffers?.Length ?? 0;
            cArray->buffers = null;
            if (cArray->n_buffers > 0)
            {
                long* lengths = null;
                int bufferCount = array.Buffers.Length;
                var storageTypeId = Types.ArrowTypeExtensions.GetStorageType(array.DataType).TypeId;
                if (storageTypeId == ArrowTypeId.BinaryView || storageTypeId == ArrowTypeId.StringView)
                {
                    lengths = (long*)sharedOwner.Allocate(8 * bufferCount); // overallocation to avoid edge case
                    bufferCount++;
                    cArray->n_buffers++;
                }

                cArray->buffers = (byte**)sharedOwner.Allocate(bufferCount * IntPtr.Size);
                for (int i = 0; i < array.Buffers.Length; i++)
                {
                    ArrowBuffer buffer = array.Buffers[i];
                    IntPtr ptr;
                    if (!buffer.TryExport(sharedOwner, out ptr))
                    {
                        throw new NotSupportedException($"An ArrowArray of type {array.DataType.TypeId} could not be exported: failed on buffer #{i}");
                    }
                    cArray->buffers[i] = (byte*)ptr;
                    if (lengths != null && i >= 2)
                    {
                        lengths[i - 2] = array.Buffers[i].Length;
                    }
                }

                if (lengths != null)
                {
                    cArray->buffers[array.Buffers.Length] = (byte*)lengths;
                }

                // A zero-length array may have an empty offsets buffer (e.g. when read from IPC),
                // but consumers expect offset + 1 offsets, so export zeros in its place.
                int offsetWidth = GetOffsetWidth(storageTypeId);
                if (offsetWidth > 0 && array.Length == 0 && array.Buffers[1].IsEmpty)
                {
                    int byteLength = checked((array.Offset + 1) * offsetWidth);
                    IntPtr zeros = sharedOwner.Allocate(byteLength);
                    new Span<byte>((void*)zeros, byteLength).Clear();
                    cArray->buffers[1] = (byte*)zeros;
                }
            }

            cArray->n_children = array.Children?.Length ?? 0;
            cArray->children = null;
            if (cArray->n_children > 0)
            {
                cArray->children = (CArrowArray**)sharedOwner.Allocate(IntPtr.Size * array.Children.Length);
                for (int i = 0; i < array.Children.Length; i++)
                {
                    cArray->children[i] = MakeArray(sharedOwner);
                    ConvertArray(sharedOwner, array.Children[i], cArray->children[i]);
                }
            }

            cArray->dictionary = null;
            if (array.Dictionary != null)
            {
                cArray->dictionary = MakeArray(sharedOwner);
                ConvertArray(sharedOwner, array.Dictionary, cArray->dictionary);
            }
        }

        private unsafe static void ConvertRecordBatch(ExportedAllocationOwner sharedOwner, RecordBatch batch, CArrowArray* cArray)
        {
            cArray->length = batch.Length;
            cArray->offset = 0;
            cArray->null_count = 0;
            // Set by SetRelease once the whole batch has been converted
            cArray->release = default;
            cArray->private_data = null;

            cArray->n_buffers = 1;
            cArray->buffers = (byte**)sharedOwner.Allocate(IntPtr.Size);
            cArray->buffers[0] = null;

            cArray->n_children = batch.ColumnCount;
            cArray->children = null;
            // XXX sharing the same ExportedAllocationOwner for all columns
            // and child arrays makes memory tracking inflexible.
            // If the consumer keeps only a single record batch column,
            // the entire record batch memory is nevertheless kept alive.
            if (cArray->n_children > 0)
            {
                cArray->children = (CArrowArray**)sharedOwner.Allocate(IntPtr.Size * batch.ColumnCount);
                int i = 0;
                foreach (IArrowArray child in batch.Arrays)
                {
                    cArray->children[i] = MakeArray(sharedOwner);
                    ConvertArray(sharedOwner, child.Data, cArray->children[i]);
                    i++;
                }
            }

            cArray->dictionary = null;
        }

#if NET5_0_OR_GREATER
        [UnmanagedCallersOnly]
#endif
        private unsafe static void ReleaseArray(CArrowArray* cArray)
        {
            for (long i = 0; i < cArray->n_children; i++)
            {
                CArrowArray.CallReleaseFunc(cArray->children[i]);
            }
            if (cArray->dictionary != null)
            {
                CArrowArray.CallReleaseFunc(cArray->dictionary);
            }
            DisposePrivateData(&cArray->private_data);
            cArray->release = default;
        }

        /// <summary>
        /// Sets the release callbacks with <see cref="SetRelease"/>, and if that fails partway,
        /// frees the handles it made before the caller disposes the owner, so they don't keep it
        /// alive.
        /// </summary>
        private unsafe static void SetReleaseOrUndo(ExportedAllocationOwner sharedOwner, CArrowArray* cArray)
        {
            try
            {
                SetRelease(sharedOwner, cArray);
            }
            catch
            {
                UndoSetRelease(cArray);
                throw;
            }
        }

        /// <summary>
        /// Frees the handles that <see cref="SetRelease"/> made and clears the release callbacks.
        /// The owner's references aren't released one by one: the caller disposes it.
        /// </summary>
        private unsafe static void UndoSetRelease(CArrowArray* cArray)
        {
            for (long i = 0; i < cArray->n_children; i++)
            {
                UndoSetRelease(cArray->children[i]);
            }
            if (cArray->dictionary != null)
            {
                UndoSetRelease(cArray->dictionary);
            }
            if (cArray->private_data != null)
            {
                GCHandle.FromIntPtr((IntPtr)cArray->private_data).Free();
                cArray->private_data = null;
            }
            cArray->release = default;
        }

        /// <summary>
        /// Sets the release callback of <paramref name="cArray"/> and everything under it, once
        /// conversion has succeeded. Until then nothing refers to the owner, so a failed export
        /// leaves nothing for a consumer to release.
        /// </summary>
        private unsafe static void SetRelease(ExportedAllocationOwner sharedOwner, CArrowArray* cArray)
        {
            for (long i = 0; i < cArray->n_children; i++)
            {
                SetRelease(sharedOwner, cArray->children[i]);
            }
            if (cArray->dictionary != null)
            {
                SetRelease(sharedOwner, cArray->dictionary);
            }
            cArray->private_data = MakePrivateData(sharedOwner);
            cArray->release = ReleaseArrayPtr;
        }

        private unsafe static CArrowArray* MakeArray(ExportedAllocationOwner sharedOwner)
        {
            var array = (CArrowArray*)sharedOwner.Allocate(sizeof(CArrowArray));
            *array = default;
            return array;
        }

        private unsafe static void* MakePrivateData(ExportedAllocationOwner sharedOwner)
        {
            GCHandle gch = GCHandle.Alloc(sharedOwner);
            sharedOwner.IncRef();
            return (void*)GCHandle.ToIntPtr(gch);
        }

        private unsafe static void DisposePrivateData(void** ptr)
        {
            GCHandle gch = GCHandle.FromIntPtr((IntPtr)(*ptr));
            if (!gch.IsAllocated)
            {
                return;
            }
            // We can't call IDisposable.Dispose() here as we create multiple
            // GCHandles to the same object. Instead, refcounting ensures
            // timely memory deallocation when all GCHandles are freed.
            ((ExportedAllocationOwner)gch.Target).DecRef();
            gch.Free();
        }

        private static int GetOffsetWidth(ArrowTypeId typeId) => typeId switch
        {
            ArrowTypeId.Binary or ArrowTypeId.String or ArrowTypeId.List or ArrowTypeId.Map => sizeof(int),
            ArrowTypeId.LargeBinary or ArrowTypeId.LargeString or ArrowTypeId.LargeList => sizeof(long),
            _ => 0,
        };
    }
}
