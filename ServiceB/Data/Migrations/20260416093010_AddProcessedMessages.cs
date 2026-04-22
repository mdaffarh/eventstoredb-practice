using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace ServiceB.Data.Migrations
{
    /// <inheritdoc />
    public partial class AddProcessedMessages : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF OBJECT_ID(N'[ProcessedMessages]', N'U') IS NULL
BEGIN
    CREATE TABLE [ProcessedMessages] (
        [Id] BIGINT IDENTITY(1,1) NOT NULL,
        [EventId] NVARCHAR(450) NOT NULL,
        [ProcessedAtUtc] DATETIME2 NOT NULL,
        CONSTRAINT [PK_ProcessedMessages] PRIMARY KEY ([Id])
    );
END

IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE [name] = N'IX_ProcessedMessages_EventId'
      AND [object_id] = OBJECT_ID(N'[ProcessedMessages]'))
BEGIN
    CREATE UNIQUE INDEX [IX_ProcessedMessages_EventId] ON [ProcessedMessages]([EventId]);
END");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF OBJECT_ID(N'[ProcessedMessages]', N'U') IS NOT NULL
BEGIN
    DROP TABLE [ProcessedMessages];
END");
        }
    }
}
