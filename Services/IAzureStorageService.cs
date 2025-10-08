// Services/IAzureStorageService.cs
using System.Collections.Generic;
using System.Threading.Tasks;
using Azure.Data.Tables;
using Microsoft.AspNetCore.Http;

namespace ABCRetailers.Services
{
    public interface IAzureStorageService
    {
        // Table Operations
        Task<List<T>> GetAllEntitiesAsync<T>() where T : class, ITableEntity, new();
        Task<T?> GetEntityAsync<T>(string partitionKey, string rowKey) where T : class, ITableEntity, new();
        Task<T> AddEntityAsync<T>(T entity) where T : class, ITableEntity, new();
        Task<T> UpdateEntityAsync<T>(T entity) where T : class, ITableEntity, new();
        Task DeleteEntityAsync<T>(string partitionKey, string rowKey) where T : class, ITableEntity, new();

        // Blob Operations
        Task<string> UploadImageAsync(IFormFile file, string containerName);
        Task<string> UploadFileAsync(IFormFile file, string containerName);
        Task DeleteBlobAsync(string blobName, string containerName);

        // Queue Operations
        Task SendMessageAsync(string message, string queueName);
        Task<string?> ReceiveMessageAsync(string queueName);

        // File Share Operations
        Task<string> UploadToFileShareAsync(IFormFile file, string shareName, string directoryName = " ");
        Task<byte[]> DownloadFromFileShareAsync(string shareName, string fileName, string directoryName = " ");
    }
}