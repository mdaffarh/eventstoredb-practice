using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace ServiceA.Data.Migrations
{
    /// <inheritdoc />
    public partial class AddLastAppliedEventNumberToCustomers : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF COL_LENGTH(N'[Customers]', N'LastAppliedEventNumber') IS NULL
BEGIN
    ALTER TABLE [Customers]
    ADD [LastAppliedEventNumber] BIGINT NOT NULL CONSTRAINT [DF_Customers_LastAppliedEventNumber] DEFAULT(0);
END");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(@"
IF COL_LENGTH(N'[Customers]', N'LastAppliedEventNumber') IS NOT NULL
BEGIN
    IF EXISTS (
        SELECT 1
        FROM sys.default_constraints dc
        JOIN sys.columns c ON c.default_object_id = dc.object_id
        JOIN sys.tables t ON t.object_id = c.object_id
        WHERE t.name = N'Customers' AND c.name = N'LastAppliedEventNumber')
    BEGIN
        DECLARE @sql NVARCHAR(MAX);
        SELECT @sql = N'ALTER TABLE [Customers] DROP CONSTRAINT [' + dc.name + N']'
        FROM sys.default_constraints dc
        JOIN sys.columns c ON c.default_object_id = dc.object_id
        JOIN sys.tables t ON t.object_id = c.object_id
        WHERE t.name = N'Customers' AND c.name = N'LastAppliedEventNumber';

        EXEC(@sql);
    END

    ALTER TABLE [Customers] DROP COLUMN [LastAppliedEventNumber];
END");
        }
    }
}
