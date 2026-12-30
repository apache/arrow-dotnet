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
using System.Buffers.Binary;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Google.FlatBuffers;
using Xunit;

namespace Apache.Arrow.Tests
{
    /// <summary>
    /// Reads schemas whose fields are nested deeply, or refer to each other in ways that no writer produces.
    /// </summary>
    public class SchemaNestingTests
    {
        // The innermost field is not a list, so it takes one level.
        private const int MaxLists = MessageSerializer.MaxFieldDepth - 1;

        public const string MoreThanFits = "more fields and metadata than fit in its message";

        [Theory]
        [InlineData(1)]
        [InlineData(MaxLists)]
        public async Task FieldsNestedToTheLimit_AreRead(int lists)
        {
            byte[] schema = BuildSchema(builder => NestedLists(builder, lists), out _);

            Assert.Equal(lists, CountLists(ReadStream(schema)));
            Assert.Equal(lists, CountLists(await ReadStreamAsync(schema)));
            Assert.Equal(lists, CountLists(ReadMemory(schema)));
        }

        [Theory]
        [InlineData(MaxLists + 1)]
        [InlineData(100_000)]
        public Task FieldsNestedPastTheLimit_AreRejected(int lists)
        {
            byte[] schema = BuildSchema(builder => NestedLists(builder, lists), out _);

            return AssertRejected(schema, $"nested more than {MessageSerializer.MaxFieldDepth} deep");
        }

        [Fact]
        public Task FieldThatIsItsOwnChild_IsRejected()
        {
            int children = 0;
            byte[] schema = BuildSchema(
                builder =>
                {
                    VectorOffset vector = Flatbuf.Field.CreateChildrenVector(builder, new[] { Leaf(builder) });
                    children = vector.Value;
                    return List(builder, vector);
                },
                out int field);

            // Offsets count from the end of the message. The one child of the list becomes the list itself.
            int child = schema.Length - children + sizeof(int);
            BinaryPrimitives.WriteInt32LittleEndian(schema.AsSpan(child), schema.Length - field - child);

            return AssertRejected(schema, MoreThanFits);
        }

        [Fact]
        public Task FieldsThatShareTheirChildren_AreRejected()
        {
            byte[] schema = BuildSchema(builder => SharedStructs(builder, 100), out _);

            return AssertRejected(schema, MoreThanFits);
        }

        [Fact]
        public Task MoreChildrenThanFitInTheMessage_AreRejected()
        {
            int children = 0;
            byte[] schema = BuildSchema(
                builder =>
                {
                    VectorOffset vector = Flatbuf.Field.CreateChildrenVector(builder, new[] { Leaf(builder) });
                    children = vector.Value;
                    return List(builder, vector);
                },
                out _);
            BinaryPrimitives.WriteInt32LittleEndian(schema.AsSpan(schema.Length - children), int.MaxValue);

            return AssertRejected(schema, MoreThanFits);
        }

        [Fact]
        public void DataAfterTheSchema_DoesNotRaiseTheLimit()
        {
            using var reader = new ArrowStreamReader(new ReadOnlyMemory<byte>(SharedStructsWithDataAfterTheSchema()));
            Assert.Contains(MoreThanFits, Assert.Throws<InvalidDataException>(() => reader.Schema).Message);
        }

        /// <summary>
        /// A schema of 2,047 fields in a message of a few hundred bytes. The megabyte after it would have room for them.
        /// </summary>
        public static byte[] SharedStructsWithDataAfterTheSchema()
        {
            byte[] schema = BuildSchema(builder => SharedStructs(builder, 10), out _);
            return ToStream(schema).Concat(new byte[1 << 20]).ToArray();
        }

        [Fact]
        public async Task SchemaMetadata_IsRead()
        {
            byte[] schema = BuildSchemaWithMetadata(
                builder => Enumerable.Range(0, 1000).Select(i => KeyValue(builder, i.ToString())).ToArray());

            Assert.Equal(1000, ReadStream(schema).Metadata.Count);
            Assert.Equal(1000, (await ReadStreamAsync(schema)).Metadata.Count);
            Assert.Equal(1000, ReadMemory(schema).Metadata.Count);
        }

        [Fact]
        public Task SchemaMetadataThatSharesAnEntry_IsRejected()
        {
            byte[] schema = BuildSchemaWithMetadata(
                builder => Enumerable.Repeat(KeyValue(builder, "key"), 1000).ToArray());

            return AssertRejected(schema, MoreThanFits);
        }

        [Fact]
        public void FileWithFieldThatIsItsOwnChild_IsRejected()
        {
            var builder = new FlatBufferBuilder(256);
            VectorOffset vector = Flatbuf.Field.CreateChildrenVector(builder, new[] { Leaf(builder) });
            Offset<Flatbuf.Field> field = List(builder, vector);
            Offset<Flatbuf.Schema> schema = Flatbuf.Schema.CreateSchema(
                builder, fieldsOffset: Flatbuf.Schema.CreateFieldsVector(builder, new[] { field }));
            builder.Finish(Flatbuf.Footer.CreateFooter(builder, Flatbuf.MetadataVersion.V5, schema).Value);
            byte[] footer = builder.SizedByteArray();
            int child = footer.Length - vector.Value + sizeof(int);
            BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(child), footer.Length - field.Value - child);

            byte[] magic = Encoding.ASCII.GetBytes("ARROW1");
            byte[] file = magic.Concat(new byte[2]).Concat(footer).Concat(LittleEndian(footer.Length)).Concat(magic).ToArray();

            using var reader = new ArrowFileReader(new MemoryStream(file));
            Assert.Throws<InvalidDataException>(() => reader.Schema);
        }

        private static async Task AssertRejected(byte[] schema, string message)
        {
            Assert.Contains(message, Assert.Throws<InvalidDataException>(() => ReadStream(schema)).Message);
            Assert.Contains(message, (await Assert.ThrowsAsync<InvalidDataException>(() => ReadStreamAsync(schema))).Message);
            Assert.Contains(message, Assert.Throws<InvalidDataException>(() => ReadMemory(schema)).Message);
        }

        private static Schema ReadStream(byte[] schema)
        {
            using var reader = new ArrowStreamReader(new MemoryStream(ToStream(schema)));
            return reader.Schema;
        }

        private static async Task<Schema> ReadStreamAsync(byte[] schema)
        {
            using var reader = new ArrowStreamReader(new MemoryStream(ToStream(schema)));
            return await reader.GetSchema();
        }

        private static Schema ReadMemory(byte[] schema)
        {
            using var reader = new ArrowStreamReader(new ReadOnlyMemory<byte>(ToStream(schema)));
            return reader.Schema;
        }

        private static int CountLists(Schema schema)
        {
            int lists = 0;
            IArrowType type = Assert.Single(schema.FieldsList).DataType;
            while (type is ListType list)
            {
                lists++;
                type = list.ValueDataType;
            }
            Assert.IsType<BooleanType>(type);
            return lists;
        }

        // A schema message with one field. Its offset counts from the end of the message.
        private static byte[] BuildSchema(Func<FlatBufferBuilder, Offset<Flatbuf.Field>> build, out int field)
        {
            var builder = new FlatBufferBuilder(256);
            Offset<Flatbuf.Field> root = build(builder);
            field = root.Value;
            return BuildMessage(builder, Flatbuf.Schema.CreateSchema(
                builder, fieldsOffset: Flatbuf.Schema.CreateFieldsVector(builder, new[] { root })));
        }

        // A schema message without fields.
        private static byte[] BuildSchemaWithMetadata(Func<FlatBufferBuilder, Offset<Flatbuf.KeyValue>[]> build)
        {
            var builder = new FlatBufferBuilder(256);
            return BuildMessage(builder, Flatbuf.Schema.CreateSchema(
                builder, custom_metadataOffset: Flatbuf.Schema.CreateCustomMetadataVector(builder, build(builder))));
        }

        private static byte[] BuildMessage(FlatBufferBuilder builder, Offset<Flatbuf.Schema> schema)
        {
            builder.Finish(Flatbuf.Message.CreateMessage(
                builder, Flatbuf.MetadataVersion.V5, Flatbuf.MessageHeader.Schema, schema.Value).Value);
            return builder.SizedByteArray();
        }

        private static Offset<Flatbuf.KeyValue> KeyValue(FlatBufferBuilder builder, string key)
        {
            return Flatbuf.KeyValue.CreateKeyValue(builder, builder.CreateString(key), builder.CreateSharedString(""));
        }

        private static Offset<Flatbuf.Field> NestedLists(FlatBufferBuilder builder, int lists)
        {
            Offset<Flatbuf.Field> field = Leaf(builder);
            for (int i = 0; i < lists; i++)
            {
                field = List(builder, Flatbuf.Field.CreateChildrenVector(builder, new[] { field }));
            }
            return field;
        }

        // Every struct has the struct below it as its child twice, so they stand for more than 2^structs fields.
        private static Offset<Flatbuf.Field> SharedStructs(FlatBufferBuilder builder, int structs)
        {
            Offset<Flatbuf.Field> field = Leaf(builder);
            for (int i = 0; i < structs; i++)
            {
                field = Struct(builder, Flatbuf.Field.CreateChildrenVector(builder, new[] { field, field }));
            }
            return field;
        }

        private static Offset<Flatbuf.Field> Leaf(FlatBufferBuilder builder)
        {
            Flatbuf.Bool.StartBool(builder);
            int type = Flatbuf.Bool.EndBool(builder).Value;
            return Field(builder, Flatbuf.Type.Bool, type, default);
        }

        private static Offset<Flatbuf.Field> List(FlatBufferBuilder builder, VectorOffset children)
        {
            Flatbuf.List.StartList(builder);
            int type = Flatbuf.List.EndList(builder).Value;
            return Field(builder, Flatbuf.Type.List, type, children);
        }

        private static Offset<Flatbuf.Field> Struct(FlatBufferBuilder builder, VectorOffset children)
        {
            Flatbuf.Struct_.StartStruct_(builder);
            int type = Flatbuf.Struct_.EndStruct_(builder).Value;
            return Field(builder, Flatbuf.Type.Struct_, type, children);
        }

        private static Offset<Flatbuf.Field> Field(FlatBufferBuilder builder, Flatbuf.Type type, int typeOffset, VectorOffset children)
        {
            StringOffset name = builder.CreateSharedString("item");
            return Flatbuf.Field.CreateField(builder, name, true, type, typeOffset, childrenOffset: children);
        }

        // Puts the message in a stream without record batches.
        private static byte[] ToStream(byte[] message)
        {
            byte[] continuation = LittleEndian(MessageSerializer.IpcContinuationToken);
            return continuation.Concat(LittleEndian(message.Length)).Concat(message)
                .Concat(continuation).Concat(LittleEndian(0)).ToArray();
        }

        private static byte[] LittleEndian(int value)
        {
            byte[] bytes = new byte[sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(bytes, value);
            return bytes;
        }
    }
}
