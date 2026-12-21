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
using System.IO;
using System.Linq;

namespace Apache.Arrow.Types
{
    public enum UnionMode
    {
        Sparse,
        Dense
    }

    public sealed class UnionType : NestedType
    {
        // Type ids are signed 8-bit values, so a valid id is between 0 and 127.
        private const int MaxTypeId = 127;

        // Maps each type id to the index of its child, or -1 if no child has that id.
        private readonly int[] _childIndices;

        public override ArrowTypeId TypeId => ArrowTypeId.Union;
        public override string Name => "union";

        public UnionMode Mode { get; }

        public int[] TypeIds { get; }

        public UnionType(
            IEnumerable<Field> fields, IEnumerable<int> typeIds,
            UnionMode mode = UnionMode.Sparse)
            : base(fields.ToArray())
        {
            TypeIds = typeIds.ToArray();
            Mode = mode;

            _childIndices = new int[MaxTypeId + 1];
            _childIndices.AsSpan().Fill(-1);
            for (int i = 0; i < TypeIds.Length; i++)
            {
                if (TypeIds[i] >= 0 && TypeIds[i] <= MaxTypeId)
                {
                    _childIndices[TypeIds[i]] = i;
                }
            }
        }

        public override void Accept(IArrowTypeVisitor visitor) => Accept(this, visitor);

        /// <summary>
        /// Gets the index of the child that a value from a union array's types buffer refers to.
        /// </summary>
        internal int GetChildIndex(byte typeId)
        {
            int childIndex = typeId <= MaxTypeId ? _childIndices[typeId] : -1;
            if (childIndex < 0)
            {
                throw new InvalidDataException($"Type id {typeId} is not one of the union's type ids");
            }
            return childIndex;
        }
    }
}
