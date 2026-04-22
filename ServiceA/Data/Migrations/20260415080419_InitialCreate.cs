using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace ServiceA.Data.Migrations
{
    /// <inheritdoc />
    public partial class InitialCreate : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            // Support existing databases created before migrations were introduced.
            migrationBuilder.Sql(@"
IF OBJECT_ID(N'[Customers]', N'U') IS NULL
BEGIN
    CREATE TABLE [Customers] (
        [Id] INT IDENTITY(1,1) NOT NULL,
        [CustomerId] UNIQUEIDENTIFIER NOT NULL,
        [Name] NVARCHAR(MAX) NOT NULL,
        [Email] NVARCHAR(MAX) NOT NULL,
        CONSTRAINT [PK_Customers] PRIMARY KEY ([Id])
    );
END

IF COL_LENGTH('Customers', 'CustomerId') IS NULL
BEGIN
    ALTER TABLE [Customers]
    ADD [CustomerId] UNIQUEIDENTIFIER NOT NULL CONSTRAINT [DF_Customers_CustomerId] DEFAULT NEWID();
END

IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE [name] = N'IX_Customers_CustomerId'
      AND [object_id] = OBJECT_ID(N'[Customers]'))
BEGIN
    CREATE UNIQUE INDEX [IX_Customers_CustomerId] ON [Customers]([CustomerId]);
END

IF OBJECT_ID(N'[OutboxMessages]', N'U') IS NULL
BEGIN
    CREATE TABLE [OutboxMessages] (
        [Id] BIGINT IDENTITY(1,1) NOT NULL,
        [EventType] NVARCHAR(MAX) NOT NULL,
        [Payload] NVARCHAR(MAX) NOT NULL,
        [CreatedAt] DATETIME2 NOT NULL,
        [ProcessedAt] DATETIME2 NULL,
        [LastError] NVARCHAR(MAX) NULL,
        CONSTRAINT [PK_OutboxMessages] PRIMARY KEY ([Id])
    );
END");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF OBJECT_ID(N'[OutboxMessages]', N'U') IS NOT NULL
BEGIN
    DROP TABLE [OutboxMessages];
END

IF OBJECT_ID(N'[Customers]', N'U') IS NOT NULL
BEGIN
    DROP TABLE [Customers];
END");
        }
    }
}
