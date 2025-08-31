using System;
using System.IO;
using System.Net.Sockets;
using System.Threading.Tasks;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace TcpMongoClientApp
{
    /// <summary>
    /// Исключение, выбрасываемое при попытке вставить дубликат по бизнес-ключу.
    /// </summary>
    public class DuplicateKeyException : Exception
    {
        public DuplicateKeyException(string message) : base(message) { }
    }

    /// <summary>
    /// TCP-клиент для MongoDB: отправка OP_MSG и получение BSON-ответов.
    /// </summary>
    public class TcpMongoClient : IDisposable
    {
        private readonly string _host = "localhost";
        private readonly int _port = 27017;
        private TcpClient _tcp;
        private NetworkStream _stream;
        private int _requestId = 1;

        /// <summary>
        /// Устанавливает TCP-соединение и выполняет handshake (hello).
        /// </summary>
        public async Task ConnectAsync()
        {
            _tcp = new TcpClient();
            await _tcp.ConnectAsync(_host, _port);
            _stream = _tcp.GetStream();

            var helloCmd = new BsonDocument { ["hello"] = 1 };
            var reply = await SendCommandAsync("admin", helloCmd);
            Console.WriteLine("Handshake reply: " + reply);
        }

        /// <summary>
        /// Вставляет документ с проверкой отсутствия дубликата по полю idField.
        /// </summary>
        public async Task<BsonDocument> InsertAsync(
            string db,
            string collection,
            BsonDocument doc,
            string idField)
        {
            if (!doc.Contains(idField))
                throw new ArgumentException($"Документ не содержит поле '{idField}'", nameof(idField));

            // Проверяем, что такого документа ещё нет
            await EnsureNotExistsAsync(db, collection, new BsonDocument(idField, doc[idField]));

            var cmd = new BsonDocument
            {
                ["insert"] = collection,
                ["documents"] = new BsonArray { doc }
            };
            return await SendCommandAsync(db, cmd);
        }

        /// <summary>
        /// Ищет документы по фильтру; не меняется.
        /// </summary>
        public Task<BsonDocument> FindAsync(
            string db,
            string collection,
            BsonDocument filter)
        {
            var cmd = new BsonDocument
            {
                ["find"] = collection,
                ["filter"] = filter
            };
            return SendCommandAsync(db, cmd);
        }

        /// <summary>
        /// Обновляет документы по фильтру; не меняется.
        /// </summary>
        public Task<BsonDocument> UpdateAsync(
            string db,
            string collection,
            BsonDocument filter,
            BsonDocument update)
        {
            var cmd = new BsonDocument
            {
                ["update"] = collection,
                ["updates"] = new BsonArray
                {
                    new BsonDocument
                    {
                        ["q"] = filter,
                        ["u"] = update
                    }
                }
            };
            return SendCommandAsync(db, cmd);
        }

        /// <summary>
        /// Удаляет документы по фильтру; не меняется.
        /// </summary>
        public Task<BsonDocument> DeleteAsync(
            string db,
            string collection,
            BsonDocument filter)
        {
            var cmd = new BsonDocument
            {
                ["delete"] = collection,
                ["deletes"] = new BsonArray
                {
                    new BsonDocument
                    {
                        ["q"]     = filter,
                        ["limit"] = 0
                    }
                }
            };
            return SendCommandAsync(db, cmd);
        }

        /// <summary>
        /// Проверяет, что в коллекции нет документов, удовлетворяющих фильтру.
        /// </summary>
        private async Task EnsureNotExistsAsync(
            string db,
            string collection,
            BsonDocument filter)
        {
            var reply = await FindAsync(db, collection, filter);
            var firstBatch = reply["cursor"].AsBsonDocument["firstBatch"].AsBsonArray;
            if (firstBatch.Count > 0)
            {
                throw new DuplicateKeyException(
                    $"Документ в {db}.{collection} с {filter} уже существует.");
            }
        }

        /// <summary>
        /// Формирует и отправляет OP_MSG, затем читает и десериализует первый BSON-документ ответа.
        /// </summary>
        private async Task<BsonDocument> SendCommandAsync(
            string database,
            BsonDocument command)
        {
            using var ms = new MemoryStream();
            ms.Write(new byte[4]);                // placeholder for message length
            WriteInt32(ms, _requestId++);         // requestID
            WriteInt32(ms, 0);                    // responseTo
            WriteInt32(ms, 2013);                 // opCode = OP_MSG
            WriteInt32(ms, 0);                    // flagBits
            ms.WriteByte(0);                      // section kind = 0 (body)

            var fullCmd = new BsonDocument(command) { ["$db"] = database };
            var cmdBytes = fullCmd.ToBson();
            ms.Write(cmdBytes, 0, cmdBytes.Length);

            var msgBytes = ms.ToArray();
            BitConverter.GetBytes(msgBytes.Length).CopyTo(msgBytes, 0);

            // Отправляем запрос
            await _stream.WriteAsync(msgBytes, 0, msgBytes.Length);

            // Читаем заголовок ответа
            var header = new byte[16];
            await ReadExactAsync(_stream, header, 16);
            var totalLen = BitConverter.ToInt32(header, 0);
            var bodyLen = totalLen - 16;


            var body = new byte[bodyLen];
            await ReadExactAsync(_stream, body, bodyLen);

            // Десериализуем первый документ из body
            using var msBody = new MemoryStream(body);
            ReadInt32(msBody);                     // flagBits
            var kind = msBody.ReadByte();          // section kind = 0
            if (kind != 0)
                throw new InvalidOperationException($"Unexpected section kind: {kind}");

            var reader = new BsonBinaryReader(msBody);
            var context = BsonDeserializationContext.CreateRoot(reader);
            var serializer = BsonSerializer.LookupSerializer<BsonDocument>();
            return serializer.Deserialize(context);
        }

        private static async Task ReadExactAsync(Stream stream, byte[] buffer, int count)
        {
            var offset = 0;
            while (offset < count)
            {
                var read = await stream.ReadAsync(buffer, offset, count - offset);
                if (read == 0) throw new EndOfStreamException();
                offset += read;
            }
        }

        private static int ReadInt32(Stream s)
        {
            var buf = new byte[4];
            var read = s.Read(buf, 0, 4);
            if (read < 4) throw new EndOfStreamException();
            return BitConverter.ToInt32(buf, 0);
        }

        private static void WriteInt32(Stream s, int value)
        {
            s.Write(BitConverter.GetBytes(value), 0, 4);
        }

        public void Dispose()
        {
            _stream?.Dispose();
            _tcp?.Close();
        }
    }

    class Program
    {
        static async Task Main()
        {
            using var client = new TcpMongoClient();
            await client.ConnectAsync();

            // --- CRUD для customers с проверкой дубликатов ---
            var customer = new BsonDocument
            {
                ["customerId"] = 1006,
                ["name"] = "Григорий Потёмкин",
                ["address"] = new BsonDocument
                {
                    ["street"] = "Невский проспект, 43",
                    ["city"] = "Санкт-Петербург",
                    ["zip"] = "190000"
                },
                ["balance"] = 250.0
            };
            try
            {
                Console.WriteLine("Insert customer: " +
                    await client.InsertAsync("tpcc", "customers", customer, "customerId"));
            }
            catch (DuplicateKeyException ex)
            {
                Console.WriteLine("Insert customer failed: " + ex.Message);
            }
            Console.WriteLine("Find customer: " +
                await client.FindAsync("tpcc", "customers", new BsonDocument("customerId", 1006)));
            Console.WriteLine("Update customer: " +
                await client.UpdateAsync("tpcc", "customers",
                    new BsonDocument("customerId", 1006),
                    new BsonDocument("$set", new BsonDocument("balance", 300.0))));
            Console.WriteLine("Delete customer: " +
                await client.DeleteAsync("tpcc", "customers",
                    new BsonDocument("customerId", 1006)));

            // --- CRUD для warehouses ---
            var warehouse = new BsonDocument { ["warehouseId"] = 6, ["location"] = "Ростов-на-Дону" };
            try
            {
                Console.WriteLine("Insert warehouse: " +
                    await client.InsertAsync("tpcc", "warehouses", warehouse, "warehouseId"));
            }
            catch (DuplicateKeyException ex)
            {
                Console.WriteLine("Insert warehouse failed: " + ex.Message);
            }
            Console.WriteLine("Find warehouse: " +
                await client.FindAsync("tpcc", "warehouses", new BsonDocument("warehouseId", 6)));
            Console.WriteLine("Update warehouse: " +
                await client.UpdateAsync("tpcc", "warehouses",
                    new BsonDocument("warehouseId", 6),
                    new BsonDocument("$set", new BsonDocument("location", "Краснодар"))));
            Console.WriteLine("Delete warehouse: " +
                await client.DeleteAsync("tpcc", "warehouses",
                    new BsonDocument("warehouseId", 6)));

            // --- CRUD для items ---
            var item = new BsonDocument { ["itemId"] = 506, ["name"] = "Widget C", ["price"] = 12.75 };
            try
            {
                Console.WriteLine("Insert item: " +
                    await client.InsertAsync("tpcc", "items", item, "itemId"));
            }
            catch (DuplicateKeyException ex)
            {
                Console.WriteLine("Insert item failed: " + ex.Message);
            }
            Console.WriteLine("Find item: " +
                await client.FindAsync("tpcc", "items", new BsonDocument("itemId", 506)));
            Console.WriteLine("Update item: " +
                await client.UpdateAsync("tpcc", "items",
                    new BsonDocument("itemId", 506),
                    new BsonDocument("$set", new BsonDocument("price", 13.50))));
            Console.WriteLine("Delete item: " +
                await client.DeleteAsync("tpcc", "items",
                    new BsonDocument("itemId", 506)));

            // --- CRUD для stock ---
            var stock = new BsonDocument { ["warehouseId"] = 1, ["itemId"] = 501, ["quantity"] = 1200 };
            try
            {
                Console.WriteLine("Insert stock: " +
                    await client.InsertAsync("tpcc", "stock", stock, "itemId")); // key на itemId или composite в реальности
            }
            catch (DuplicateKeyException ex)
            {
                Console.WriteLine("Insert stock failed: " + ex.Message);
            }
            Console.WriteLine("Find stock: " +
                await client.FindAsync("tpcc", "stock",
                    new BsonDocument { { "warehouseId", 1 }, { "itemId", 501 } }));
            Console.WriteLine("Update stock: " +
                await client.UpdateAsync("tpcc", "stock",
                    new BsonDocument { { "warehouseId", 1 }, { "itemId", 501 } },
                    new BsonDocument("$inc", new BsonDocument("quantity", -200))));
            Console.WriteLine("Delete stock: " +
                await client.DeleteAsync("tpcc", "stock",
                    new BsonDocument { { "warehouseId", 1 }, { "itemId", 501 } }));

            // --- CRUD для orders (только вставка + поиск) ---
            var order = new BsonDocument
            {
                ["orderId"] = 2006,
                ["customerId"] = 1001,
                ["warehouseId"] = 1,
                ["orderDate"] = DateTime.UtcNow,
                ["items"] = new BsonArray
                {
                    new BsonDocument { ["itemId"] = 503, ["quantity"] = 2, ["price"] = 20.0 }
                }
            };
            try
            {
                Console.WriteLine("Insert order: " +
                    await client.InsertAsync("tpcc", "orders", order, "orderId"));
            }
            catch (DuplicateKeyException ex)
            {
                Console.WriteLine("Insert order failed: " + ex.Message);
            }
            Console.WriteLine("Find order: " +
                await client.FindAsync("tpcc", "orders", new BsonDocument("orderId", 2006)));

            Console.WriteLine("Done.");
        }
    }
}
