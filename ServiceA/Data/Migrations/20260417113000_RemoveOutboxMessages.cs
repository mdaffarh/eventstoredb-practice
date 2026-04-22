using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace ServiceA.Data.Migrations
{
    /// <inheritdoc />
    public partial class RemoveOutboxMessages : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF OBJECT_ID(N'[OutboxMessages]', N'U') IS NOT NULL
BEGIN
    DROP TABLE [OutboxMessages];
END");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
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
    }
}
