using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using ABCRetailers.Models;
using Azure;
using Azure.Data.Tables;
using Azure.Storage.Blobs;
using Azure.Storage.Files.Shares;
using Azure.Storage.Queues;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace ABCRetailers.Services
{
    public class AzureStorageService : IAzureStorageService
    {
        private readonly TableServiceClient _tableServiceClient;
        private readonly BlobServiceClient _blobServiceClient;
        private readonly QueueServiceClient _queueServiceClient;
        private readonly ShareServiceClient _shareServiceClient;
        private readonly ILogger<AzureStorageService> _logger;

        public AzureStorageService(IConfiguration configuration, ILogger<AzureStorageService> logger)
        {
            string connectionString =
                configuration.GetConnectionString("AzureStorage")
                ?? throw new InvalidOperationException("Azure Storage connection string is missing.");

            _tableServiceClient = new TableServiceClient(connectionString);
            _blobServiceClient = new BlobServiceClient(connectionString);
            _queueServiceClient = new QueueServiceClient(connectionString);
            _shareServiceClient = new ShareServiceClient(connectionString);
            _logger = logger;

            InitializeStorageAsync().Wait();
        }

        private async Task InitializeStorageAsync()
        {
            try
            {
                _logger.LogInformation("Initializing Azure Storage resources...");

                // Tables
                await _tableServiceClient.CreateTableIfNotExistsAsync("Customers");
                await _tableServiceClient.CreateTableIfNotExistsAsync("Products");
                await _tableServiceClient.CreateTableIfNotExistsAsync("Orders");

                // Blob containers
                await _blobServiceClient.GetBlobContainerClient("productimages").CreateIfNotExistsAsync();
                await _blobServiceClient.GetBlobContainerClient("paymentproofs").CreateIfNotExistsAsync();

                // Queues
                await _queueServiceClient.GetQueueClient("orderqueue").CreateIfNotExistsAsync();
                await _queueServiceClient.GetQueueClient("stockqueue").CreateIfNotExistsAsync();

                // File shares
                var contractsShare = _shareServiceClient.GetShareClient("contracts");
                await contractsShare.CreateIfNotExistsAsync();
                await contractsShare.GetRootDirectoryClient().GetSubdirectoryClient("payments").CreateIfNotExistsAsync();

                _logger.LogInformation("Azure Storage initialization complete.");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during Azure Storage initialization.");
                throw;
            }
        }

        // ---------- TABLES ----------

        private string GetTableName<T>() =>
            typeof(T).Name switch
            {
                nameof(Customer) => "Customers",
                nameof(Product) => "Products",
                nameof(Order) => "Orders",
                _ => typeof(T).Name + "s"
            };

        private TableClient GetTableClient<T>() where T : ITableEntity
            => _tableServiceClient.GetTableClient(GetTableName<T>());

        public async Task<List<T>> GetAllEntitiesAsync<T>() where T : class, ITableEntity, new()
        {
            var table = GetTableClient<T>();
            await table.CreateIfNotExistsAsync();

            var list = new List<T>();
            await foreach (var entity in table.QueryAsync<T>(e => e.PartitionKey != null))
            {
                list.Add(entity);
            }
            return list;
        }

        // Your original method kept for internal use
        public async Task<T?> GetEntityByIdAsync<T>(string partitionKey, string rowKey) where T : class, ITableEntity, new()
        {
            var table = GetTableClient<T>();
            try
            {
                var resp = await table.GetEntityAsync<T>(partitionKey, rowKey);
                return resp.Value;
            }
            catch (RequestFailedException ex) when (ex.Status == 404)
            {
                return null;
            }
        }

        // NEW: Interface-required wrapper (matches IAzureStorageService exactly)
        public Task<T?> GetEntityAsync<T>(string partitionKey, string rowKey) where T : class, ITableEntity, new()
            => GetEntityByIdAsync<T>(partitionKey, rowKey);

        // Return entity to satisfy Task<T> in interface
        public async Task<T> AddEntityAsync<T>(T entity) where T : class, ITableEntity, new()
        {
            var table = GetTableClient<T>();
            await table.CreateIfNotExistsAsync();
            await table.AddEntityAsync(entity);
            return entity;
        }

        // Return entity to satisfy Task<T> in interface
        public async Task<T> UpdateEntityAsync<T>(T entity) where T : class, ITableEntity, new()
        {
            var table = GetTableClient<T>();
            await table.UpsertEntityAsync(entity, TableUpdateMode.Replace);
            return entity;
        }

        public async Task DeleteEntityAsync<T>(string partitionKey, string rowKey) where T : class, ITableEntity, new()
        {
            var table = GetTableClient<T>();
            await table.DeleteEntityAsync(partitionKey, rowKey);
        }

        // ---------- BLOBS ----------

        public async Task<string> UploadImageAsync(IFormFile file, string containerName)
        {
            try
            {
                var container = _blobServiceClient.GetBlobContainerClient(containerName);
                await container.CreateIfNotExistsAsync(Azure.Storage.Blobs.Models.PublicAccessType.Blob);

                var blobName = $"{Guid.NewGuid()}{Path.GetExtension(file.FileName)}";
                var blob = container.GetBlobClient(blobName);

                await using var stream = file.OpenReadStream();
                await blob.UploadAsync(stream, overwrite: true);

                return blob.Uri.ToString();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error uploading image to container {Container}", containerName);
                throw;
            }
        }

        public async Task<string> UploadFileAsync(IFormFile file, string containerName)
        {
            try
            {
                var container = _blobServiceClient.GetBlobContainerClient(containerName);
                await container.CreateIfNotExistsAsync();

                var blobName = $"{DateTime.Now:yyyyMMdd_HHmmss}_{file.FileName}";
                var blob = container.GetBlobClient(blobName);

                await using var stream = file.OpenReadStream();
                await blob.UploadAsync(stream, overwrite: true);

                return blobName;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error uploading file to container {Container}", containerName);
                throw;
            }
        }

        // Kept (you already had this name)
        public async Task DeleteFileAsync(string blobName, string containerName)
        {
            var container = _blobServiceClient.GetBlobContainerClient(containerName);
            await container.GetBlobClient(blobName).DeleteIfExistsAsync();
        }

        // NEW: Interface-required name
        public Task DeleteBlobAsync(string blobName, string containerName)
            => DeleteFileAsync(blobName, containerName);

        // ---------- QUEUES ----------

        public async Task SendMessageAsync(string message, string queueName)
        {
            var queue = _queueServiceClient.GetQueueClient(queueName);
            await queue.CreateIfNotExistsAsync();
            await queue.SendMessageAsync(message);
        }

        public async Task<string?> ReceiveMessageAsync(string queueName)
        {
            var queue = _queueServiceClient.GetQueueClient(queueName);
            await queue.CreateIfNotExistsAsync();

            var resp = await queue.ReceiveMessageAsync();
            if (resp.Value is null) return null;

            await queue.DeleteMessageAsync(resp.Value.MessageId, resp.Value.PopReceipt);
            return resp.Value.MessageText;
        }

        // ---------- FILE SHARES ----------

        public async Task<string> UploadToFileShareAsync(IFormFile file, string shareName, string directoryName = " ")
        {
            var share = _shareServiceClient.GetShareClient(shareName);
            await share.CreateIfNotExistsAsync();

            var dir = string.IsNullOrWhiteSpace(directoryName) || directoryName == " "
                ? share.GetRootDirectoryClient()
                : share.GetDirectoryClient(directoryName);
            await dir.CreateIfNotExistsAsync();

            var filename = $"{DateTime.Now:yyyyMMdd_HHmmss}_{file.FileName}";
            var fileClient = dir.GetFileClient(filename);

            await using var stream = file.OpenReadStream();
            await fileClient.CreateAsync(stream.Length);
            await fileClient.UploadAsync(stream);

            return filename;
        }

        public async Task<byte[]> DownloadFromFileShareAsync(string shareName, string fileName, string directoryName = " ")
        {
            var share = _shareServiceClient.GetShareClient(shareName);
            var dir = string.IsNullOrWhiteSpace(directoryName) || directoryName == " "
                ? share.GetRootDirectoryClient()
                : share.GetDirectoryClient(directoryName);

            var file = dir.GetFileClient(fileName);
            var resp = await file.DownloadAsync();

            using var ms = new MemoryStream();
            await resp.Value.Content.CopyToAsync(ms);
            return ms.ToArray();
        }
    }
}
