using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace ServiceB.Data.Migrations
{
    /// <inheritdoc />
    public partial class RemovePersistentSubCustomers : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF OBJECT_ID(N'[PersistentSubCustomers]', N'U') IS NOT NULL
BEGIN
    DROP TABLE [PersistentSubCustomers];
END");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF OBJECT_ID(N'[PersistentSubCustomers]', N'U') IS NULL
BEGIN
    CREATE TABLE [PersistentSubCustomers] (
        [Id] BIGINT IDENTITY(1,1) NOT NULL,
        [CustomerId] UNIQUEIDENTIFIER NOT NULL,
        [Name] NVARCHAR(MAX) NOT NULL,
        [Email] NVARCHAR(MAX) NOT NULL,
        [LastEventType] NVARCHAR(MAX) NOT NULL,
        [LastEventNumber] BIGINT NOT NULL,
        [UpdatedAtUtc] DATETIME2 NOT NULL,
        CONSTRAINT [PK_PersistentSubCustomers] PRIMARY KEY ([Id])
    );
END

IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE [name] = N'IX_PersistentSubCustomers_CustomerId'
      AND [object_id] = OBJECT_ID(N'[PersistentSubCustomers]'))
BEGIN
    CREATE UNIQUE INDEX [IX_PersistentSubCustomers_CustomerId] ON [PersistentSubCustomers]([CustomerId]);
END");
        }
    }
}
