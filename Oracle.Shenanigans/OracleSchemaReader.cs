using System;
using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Diagnostics.Contracts;
using System.Globalization;
using System.Runtime.CompilerServices;
using Oracle.ManagedDataAccess.Client;
using System.Text;
using LinqToDB;
using LinqToDB.Data;
using LinqToDB.DataProvider.Oracle;
using LinqToDB.Reflection;
using LinqToDB.SchemaProvider;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

public static class Program
{
    public static async Task Main(string[] args)
    {
        var hb = Host.CreateApplicationBuilder();
            hb.Services.AddHostedService<SvcHost>();
            await hb.Build().StartAsync();
    }
}

/*Expected Json Schema:
{
  "ConnectionStrings" : {
      "generator" : "cnstr"
  },
  "codeGenerator" : {
    "oracle" : {
      "BaseMapperPath": "/path/to/mapper",
      "BaseDataObjectPath": "/path/to/data/object",
      "Requests": [
        {"Schema": "Schema1", "TableName": "Table1"},
        {"Schema": "Schema2", "TableName": "Table2"}
      ],
      "MapperNamespacePrefix": "MapperNameSpace",
      "DataObjectNamespacePrefix": "ObjectNameSpace",
      "Overrides" : {
        "SchemaNameOverride" : {
          "Schema1": "Schema3",
          "Schema2": "Schema4"
        },
        "TableNameOverride" : {
          "Table1": "Table3",
          "Table2": "Table4"
        }
      }
    } 
  }
*/
public abstract class BaseContext : DbContext
{
    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        optionsBuilder.AddInterceptors();
        base.OnConfiguring(optionsBuilder);
    }
}

public class TestInterceptorSettings
{
public int MaxReadsForWarning { get; set; }
public int MaxTimeForWarningMillis { get; set; }
}

public interface IDbEventNotifier
{
    void LargeQuery(DbCommand command, DataReaderClosingEventData eventData, InterceptionResult result);
    void LongQuery(DbCommand command, CommandExecutedEventData eventData);
    void LongQuery(DbCommand command, DataReaderClosingEventData eventData, InterceptionResult result);
}

public record LoggingDbEventNotifierOptions(bool LogTagOncePerLifetime = true, bool LogNonTagged = false)
{
}

public sealed class Base96Encoder
{
    public void derp()
    {
        const int  i = 0x7f;
        char a;
    }
    private readonly ReadOnlyMemory<char> readableChars = new[]
    {
        'a',
        '!',
        '@',
        '$',
        '%',
        '^',
        '&'
    };
}

public static class EFCoreIQueryableExtensions
{
    private static readonly char[] _pathChars = new[] { '/', Path.DirectorySeparatorChar, '\\' };
    private static ConcurrentDictionary<string, string> shortPaths = new ConcurrentDictionary<string, string>();
    public static IQueryable<T> Needful<T>(IQueryable<T> query, [CallerFilePathAttribute]string? path = null, [CallerLineNumber]int? caller = null, [CallerMemberName]string? memberName = null)
    {
        if (!string.IsNullOrWhiteSpace(path))
        {
            path = shortPaths.GetOrAdd(path, (fullPath) =>
            {
                var pathParts = fullPath.Split(_pathChars, StringSplitOptions.RemoveEmptyEntries);

                if (pathParts.Length >= 3) // if it includes at least the first folder + second folder + filename
                {
                    return string.Join(Path.DirectorySeparatorChar.ToString(), pathParts.Skip(pathParts.Length - 3));
                }

                return fullPath;
            });
        }
        /*
        if (!string.IsNullOrWhiteSpace(path))
        {
            // Use GetOrAdd method to retrieve the short path and if it doesn't exist, it computes the short path and adds to the dict
            path = shortPaths.GetOrAdd(path, (fullPath) => {
                var directoryInfo = new System.IO.DirectoryInfo(fullPath);
                var parentDirectory = directoryInfo.Parent;
                return parentDirectory != null ? $"{parentDirectory.Name}/{directoryInfo.Name}" : fullPath;
            });
        }*/

        return query.TagWith($"""
                              CallerTag
                              P-{path}
                              C-{caller}
                              M-{memberName}
                              """);
    }
}

public sealed record CallerTagInfo(string Path, string Caller, string MemberName)
{
    
    public static IReadOnlyList<CallerTagInfo> TryGetValues(string sqlText)
    {
        List<CallerTagInfo> retSet = new();

        var sp = sqlText.AsSpan();
        int st = sp.StartsWith("--") ? 1 : sp.StartsWith(Environment.NewLine) ? 2 : 0;
        while (st > 0)
        {
            if (st == 2)
            {
                sp = sp.Slice(Environment.NewLine.Length);
            }
            else 
            {
                if (sp.StartsWith("-- CallerTag"))
                {
                    sp = sp.Slice(sp.IndexOf(Environment.NewLine));
                    string p = "";
                    string c = "";
                    string mn = "";
                    int ist = sp.StartsWith(Environment.NewLine) ? 0 : 1;

                    bool TryGetTag(ref ReadOnlySpan<char> span, string tag, ref string result)
                    {
                        if (span.StartsWith(tag))
                        {
                            var idx = span.IndexOf(Environment.NewLine);
                            var len = tag.Length;
                            result = span.Slice(len, idx - len).ToString();
                            span = span.Slice(idx);
                            return true;
                        }
                        else
                        {
                            return false;
                        }
                    }

                    while (true)
                    {
                        if (TryGetTag(ref sp, "-- P-", ref p))
                        {
                        }
                        else if (TryGetTag(ref sp, "-- C-", ref c))
                        {
                        }
                        else if (TryGetTag(ref sp, "-- M-", ref mn))
                        {
                        }
                        // Each tag is separated by a newline, so if we see that we should dump.
                        else if (sp.StartsWith(Environment.NewLine) || sp.StartsWith("--") == false)
                        {
                            //End of Tags, dump it.
                            retSet.Add(new CallerTagInfo(p, c, mn));
                            sp = sp.Slice(sp.IndexOf(Environment.NewLine));
                            break;
                        }
                        else
                        {
                            if (sp.Length < Environment.NewLine.Length)
                            {
                                break;
                            }

                            sp = sp.Slice(sp.IndexOf(Environment.NewLine));
                        }
                    }
                }
                else
                {
                    var nlIdx = sp.IndexOf(Environment.NewLine);
                    if (nlIdx > 0)
                    {
                        sp = sp.Slice(nlIdx);
                    }
                    else
                    {
                        st = 0;
                    }
                }
            }
            st = sp.StartsWith("--") ? 1 : sp.StartsWith(Environment.NewLine) ? 2 : 0;
        }

        return retSet;
    }
}

public class LoggingDbEventNotifier : IDbEventNotifier
{
    private readonly ILogger<LoggingDbEventNotifier> _logger;
    private readonly LoggingDbEventNotifierOptions _options;
    private readonly ConcurrentDictionary<string, object>? _tagHolder;

    public LoggingDbEventNotifier(ILogger<LoggingDbEventNotifier> logger, LoggingDbEventNotifierOptions options)
    {
        _logger = logger;
        _options = options;
        if (_options.LogTagOncePerLifetime)
        {
            _tagHolder = new ConcurrentDictionary<string, object>();
        }
    }

    private static readonly char[] _indexSet = new[] { '\r', '\n' };
    public void LargeQuery(DbCommand command, DataReaderClosingEventData eventData, InterceptionResult result)
    {
        if (command.CommandText.StartsWith("--"))
        {
            // Haz tag, maybe
            var newLine = command.CommandText.IndexOfAny(_indexSet);
            var tag = command.CommandText.AsSpan(0, newLine).Slice("-- ".Length).ToString();
            if (_tagHolder == null || _tagHolder.TryGetValue(tag, out _))
            {
                var tagSet = CallerTagInfo.TryGetValues(command.CommandText);
                if (tagSet.Count > 0)
                {
                    _logger.LogWarning("Large Query Detected, Records Read:{ReadCount}, TotalReadTime: {TotalReadTime} Found Tags {TagSet}",
                        eventData.ReadCount, Math.Round((eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds,4 ),tagSet);
                }
                else if (_options.LogNonTagged)
                {
                    _logger.LogWarning(
                        "Large Query Detected: Records Read: {ReadCount}, TotalReadTime: {TotalReadTime},  No tags Found!", 
                        eventData.ReadCount, 
                        (eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds);
                }
            }
        }
        else if (_options.LogNonTagged)
        {
            _logger.LogWarning(
                "Large Query Detected: Records Read: {ReadCount}, TotalReadTime: {TotalReadTime},  No tags Found!", 
                eventData.ReadCount, 
                (eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds);
        }
    }

    public void LongQuery(DbCommand command, CommandExecutedEventData eventData)
    {
        if (command.CommandText.StartsWith("--"))
        {
            // Haz tag, maybe
            var newLine = command.CommandText.IndexOfAny(_indexSet);
            var tag = command.CommandText.AsSpan(0, newLine).Slice("-- ".Length).ToString();
            if (_tagHolder == null || _tagHolder.TryGetValue(tag, out _))
            {
                var tagSet = CallerTagInfo.TryGetValues(command.CommandText);
                if (tagSet.Count > 0)
                {
                    _logger.LogWarning("Long Query Detected, TotalReadTime: {TotalReadTime} Found Tags {TagSet}",
                        Math.Round((eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds, 4), tagSet.ToSeq());
                }
                else
                {
                    _logger.LogWarning(
                        "Long Query Detected: TotalReadTime: {TotalReadTime},  No tags Found!",
                        (eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds);
                }
            }
        }
        else
        {
            _logger.LogWarning(
                "Long Query Detected: TotalReadTime: {TotalReadTime},  No tags Found!",
                (eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds);
        }
    }
    
    public void LongQuery(DbCommand command, DataReaderClosingEventData eventData, InterceptionResult result)
    {
        if (command.CommandText.StartsWith("--"))
        {
            // Haz tag, maybe
            var newLine = command.CommandText.IndexOfAny(_indexSet);
            var tag = command.CommandText.AsSpan(0, newLine).Slice("-- ".Length).ToString();
            if (_tagHolder == null || _tagHolder.TryGetValue(tag, out _))
            {
                var tagSet = CallerTagInfo.TryGetValues(command.CommandText);
                if (tagSet.Count > 0)
                {
                    _logger.LogWarning("Long Query Detected, Records Read:{ReadCount}, TotalReadTime: {TotalReadTime} Found Tags {TagSet}",
                        eventData, Math.Round((eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds,4 ),tagSet);
                }
                else
                {
                    _logger.LogWarning(
                        "Long Query Detected: Records Read: {ReadCount}, TotalReadTime: {TotalReadTime},  No tags Found!", 
                        eventData.ReadCount, 
                        (eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds);
                }
            }
        }
        else
        {
            _logger.LogWarning(
                "Long Query Detected: Records Read: {ReadCount}, TotalReadTime: {TotalReadTime},  No tags Found!", 
                eventData.ReadCount, 
                (eventData.StartTime - DateTimeOffset.UtcNow).TotalSeconds);
        }
    }
}
public class TestInterceptor : DbCommandInterceptor
{
    private readonly TestInterceptorSettings _settings;
    private readonly IDbEventNotifier _notifier;

    public TestInterceptor(TestInterceptorSettings settings, IDbEventNotifier notifier)
    {
        _settings = settings;
        _notifier = notifier;
    }
    public override InterceptionResult DataReaderClosing(DbCommand command, DataReaderClosingEventData eventData,
        InterceptionResult result)
    {
        if (eventData.ReadCount > _settings.MaxReadsForWarning)
        {
            _notifier.LargeQuery(command,eventData,result);
        }
        else if (eventData.StartTime.AddMilliseconds(_settings.MaxTimeForWarningMillis) <= DateTimeOffset.UtcNow)
        {
            _notifier.LongQuery(command,eventData,result);
        }
        return base.DataReaderClosing(command, eventData, result);
    }

    public override ValueTask<InterceptionResult> DataReaderClosingAsync(DbCommand command, DataReaderClosingEventData eventData, InterceptionResult result)
    {
        return ValueTask.FromResult<InterceptionResult>(DataReaderClosing(command,eventData,result));
    }

    public override DbDataReader ReaderExecuted(DbCommand command, CommandExecutedEventData eventData, DbDataReader result)
    {
        if (eventData.Duration.TotalMilliseconds >= _settings.MaxTimeForWarningMillis)
        {
            _notifier.LongQuery(command,eventData);
        }
        return base.ReaderExecuted(command, eventData, result);
    }

    public override ValueTask<DbDataReader> ReaderExecutedAsync(DbCommand command, CommandExecutedEventData eventData, DbDataReader result,
        CancellationToken cancellationToken = default)
    {
        return ValueTask.FromResult(ReaderExecuted(command, eventData, result));
    }
}

public class SvcHost : IHostedService
{
    private readonly IConfiguration _configuration;
    private readonly OracleSchemaReader _schemaReader;

    public SvcHost(IConfiguration configuration)
    {
        _configuration = configuration;
        _schemaReader = new OracleSchemaReader(_configuration.GetConnectionString("generator")!);
    }

    private Task _pendingTask; 
    public Task StartAsync(CancellationToken cancellationToken)
    {
        var conf = _configuration.GetSection("codeGenerator").GetSection("oracle").Get<OracleSchemaReader.GenConfig>();
        if (conf == null)
        {
            Console.WriteLine("codeGenerator.oracle not defined in applicationConfig.json!");
            return Task.CompletedTask;
        }
        _schemaReader.GenerateMappingsFromConfigL2Db(conf, cancellationToken);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }
}

public class OracleSchemaReader
{
    public class GenConfig
    {
        public string BaseMapperPath { get; set; }
        public string BaseDataObjectPath { get; set; }
        public List<TableRequest> Requests { get; set; }
        public string MapperNamespacePrefix { get; set; }
        public string DataObjectNamespacePrefix { get; set; }
        public OverrideConfig? Overrides { get; set; }
    }

    public class OverrideConfig
    {
        public Dictionary<string, string> SchemaNameOverride { get; set; }
        public Dictionary<string, string> TableNameOverride { get; set; }
    }

    public record TableRequest(string Schema, string TableName);

    private readonly string connectionString;

    public OracleSchemaReader(string connectionString)
    {
        this.connectionString = connectionString;
    }

    public void GenerateMappingsFromConfig(GenConfig config, CancellationToken cancellationToken)
    {
        var cd = new Dictionary<TableRequest, (string mapping, string dataObject)>();
        foreach (var configRequest in config.Requests)
        {
            cd.Add(configRequest,
                GenerateEFMappings(configRequest.Schema, configRequest.TableName, config.DataObjectNamespacePrefix,
                    config.MapperNamespacePrefix, config.Overrides));
        }

        // TODO: Multithread? 
        foreach (var (m, c) in cd)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (config.Overrides?.SchemaNameOverride.TryGetValue(m.Schema, out var snToUse) != true)
            {
                snToUse = m.Schema;
            }
            if (config.Overrides?.TableNameOverride.TryGetValue(m.TableName, out var tnToUse) != true)
            {
                tnToUse = m.TableName;
            }
            var outDoPath = $"{config.BaseDataObjectPath}/{snToUse}/{tnToUse}.g.cs";
            var outMapPath = $"{config.BaseMapperPath}/{snToUse}/{tnToUse}.g.cs";
            Console.WriteLine($"Writing DataObject {m.Schema}.{m.TableName} : {outDoPath}");
            File.WriteAllText(outDoPath, c.dataObject);
            Console.WriteLine($"Writing Mapper {m.Schema}.{m.TableName}: {outMapPath}");
            File.WriteAllText(outMapPath, c.mapping);
        }
    }
    
    public void GenerateMappingsFromConfigL2Db(GenConfig config, CancellationToken cancellationToken)
    {
        var cd = new Dictionary<TableRequest, (string mapping, string dataObject)>();
        var reqSet = GetL2DbMappingsForSchemas(config.Requests);
        foreach (var (tr,ts) in reqSet)
        {
            cd.Add(tr,
                GenerateEFMappings(tr, ts, config.DataObjectNamespacePrefix,
                    config.MapperNamespacePrefix, config.Overrides));
        }

        // TODO: Multithread? 
        foreach (var (m, c) in cd)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (config.Overrides?.SchemaNameOverride.TryGetValue(m.Schema, out var snToUse) != true)
            {
                snToUse = m.Schema;
            }
            if (config.Overrides?.TableNameOverride.TryGetValue(m.TableName, out var tnToUse) != true)
            {
                tnToUse = m.TableName;
            }
            var outDoPath = $"{config.BaseDataObjectPath}/{snToUse}/{tnToUse}.g.cs";
            var outMapPath = $"{config.BaseMapperPath}/{snToUse}/{tnToUse}.g.cs";
            Console.WriteLine($"Writing DataObject {m.Schema}.{m.TableName} : {outDoPath}");
            File.WriteAllText(outDoPath, c.dataObject);
            Console.WriteLine($"Writing Mapper {m.Schema}.{m.TableName}: {outMapPath}");
            File.WriteAllText(outMapPath, c.mapping);
        }
    }

    public void Derp<TCtx>(IServiceProvider sp) where TCtx : DbContext
    {
        using (var db = sp.GetService<TCtx>())
        {
            var modelBuilder = new ModelBuilder(new Microsoft.EntityFrameworkCore.Metadata.Conventions.ConventionSet());
            db.Model.GetEntityTypes().ToList().ForEach(entityType =>
            {
                var tableName = entityType.GetTableName();
                Console.WriteLine($"Entity: {entityType.ClrType.Name} -> Mapped to Table: {tableName}");

                // Check primary key mapping
                var primaryKey = entityType.FindPrimaryKey();
                if (primaryKey != null)
                {
                    Console.WriteLine($"Primary Key: {primaryKey.Properties.Select(x => x.Name).Aggregate((i, j) => i + ", " + j)}");
                }

                // Check all the property mappings
                var properties = entityType.GetProperties();
                foreach (var property in properties)
                {
                    var columnName = property.GetColumnName();
                    var columnType = property.GetColumnType();
                    Console.WriteLine($"Property: {property.Name} -> Column: {columnName} (Type: {columnType})");
                }

                Console.WriteLine();
            });
        }
    }

    public Dictionary<TableRequest, TableSchema> GetL2DbMappingsForSchemas(List<TableRequest> requests)
    {
        var reqSet = requests.ToHashSet();
        var returnSet = new Dictionary<TableRequest, TableSchema>();
        using (var connection = new OracleConnection(connectionString))
        {
            using (var dc = new DataConnection(new DataOptions(new ConnectionOptions(ProviderName: ProviderName.OracleManaged, DbConnection:connection))))
            {
                var schemaData = dc.DataProvider
                    .GetSchemaProvider()
                    .GetSchema(
                        dc,
                        new GetSchemaOptions()
                        {
                            IncludedSchemas = requests.Select(a => a.Schema).Distinct().ToArray(),
                            GetProcedures = false,
                            GetForeignKeys = false,
                            LoadTable = a=> reqSet.Contains(new TableRequest(a.Schema!,a.Name))
                        });
                foreach (var tableSchema in schemaData.Tables)
                {
                    var tr = new TableRequest(tableSchema!.SchemaName!, tableSchema!.TableName!);
                    if (reqSet.Contains(tr))
                    {
                        returnSet[tr] = tableSchema;
                    }
                }
            }
        }

        return returnSet;
    }
    public (string mapping, string dataObject) GenerateEFMappings(TableRequest tr, TableSchema ts,
        string dataObjectNamespacePrefix, string mappingNamespacePrefix, OverrideConfig? overrides)
    {
            
            StringBuilder classBuilder = new StringBuilder();
            StringBuilder mappingBuilder = new StringBuilder();
            if (overrides?.SchemaNameOverride?.TryGetValue(tr.Schema, out var schemaToUse) != true)
            {
                schemaToUse = tr.Schema;
            }

            if (overrides?.TableNameOverride?.TryGetValue(tr.TableName, out var tnToUse) != true)
            {
                tnToUse = tr.TableName;
            }

            const string thisFileIsAutoGeneratedByAToolChangesToItWillBeDeleted = """
                                                                             /*
                                                                               This File is auto generated by a Tool.
                                                                               Changes to it will be deleted on run!
                                                                               */
                                                                         """;
            mappingBuilder.AppendLine(thisFileIsAutoGeneratedByAToolChangesToItWillBeDeleted);
            classBuilder.AppendLine(thisFileIsAutoGeneratedByAToolChangesToItWillBeDeleted);
            //TODO: Generated comment and using statements.
            mappingBuilder.AppendLine("using System;");
            mappingBuilder.AppendLine("using System.Collections.Concurrent;");
            mappingBuilder.AppendLine("using System.Data;");
            mappingBuilder.AppendLine("using System.Diagnostics.Contracts;");
            mappingBuilder.AppendLine("using Oracle.ManagedDataAccess.Client;");
            mappingBuilder.AppendLine("using System.Text;");
            mappingBuilder.AppendLine("using Microsoft.EntityFrameworkCore;");
            mappingBuilder.AppendLine();
            mappingBuilder.AppendLine($"using {dataObjectNamespacePrefix}.{schemaToUse};");

            mappingBuilder.AppendLine($"public namespace {mappingNamespacePrefix}.{schemaToUse}");
            mappingBuilder.AppendLine("{");
            mappingBuilder.AppendLine($"public static partial class {schemaToUse}MappingExtensions");
            mappingBuilder.AppendLine("{");
            mappingBuilder.AppendLine($"public static ModelBuilder Map{tnToUse}(this ModelBuilder modelbuilder)");
            mappingBuilder.AppendLine("{");
            mappingBuilder.AppendLine($"modelBuilder.Entity<{tnToUse}>(entity =>");
            mappingBuilder.AppendLine("{");
            var colset = ts.Columns.GroupBy(a => a.IsPrimaryKey).Where(a => a.Key).SelectMany(a => a).ToList();
            if (colset.Count == 0 || ts.IsView)
            {
                mappingBuilder.AppendLine($"entity.HasNoKey();");
            }
            else
            {
                if (colset.Count == 1)
                {
                    mappingBuilder.AppendLine($"entity.HasKey(e=>{colset[0].ColumnName});");
                }
                else
                {
                    mappingBuilder.AppendLine("entity.HasKey(e=> new {");
                    foreach (var col in colset)
                    {
                        mappingBuilder.Append($"e.{col.ColumnName},");
                    }

                    mappingBuilder.AppendLine("});");
                }
            }
            
            classBuilder.AppendLine($"public namespace {dataObjectNamespacePrefix}.{schemaToUse}");
            classBuilder.AppendLine("{");
            if (ts.IsView)
            {
                classBuilder.AppendLine("[Keyless]");
            }
            classBuilder.AppendLine($"public partial class {tnToUse}");
            classBuilder.AppendLine(" {");
            foreach (var col in ts.Columns)
            {
                var columnName = col.ColumnName;
                var oracleType = col.ColumnType;
                var isUnicode = (oracleType == "NVARCHAR2" || oracleType == "NCHAR" || oracleType == "NCLOB");
                var dataType = GetCSharpType(oracleType);
                var dataLength = col.Length;
                var nullable = col.IsNullable;
                var dataPrecision = col.Precision;
                var dataScale = col.Scale;
                var isDecimal = oracleType == "NUMBER";

                if (nullable)
                {
                    dataType += "?"; // Append question mark to denote nullable type for value types
                }

                classBuilder.AppendLine($"\tpublic {dataType} {columnName} {{ get; set; }}");

                mappingBuilder.AppendLine($"\tentity.Property(e => e.{columnName}).HasColumnName(\"{columnName}\")");
                
                if (!nullable)
                { 
                    mappingBuilder.AppendLine(".IsRequired()");
                }
                if (dataType == "string")
                {
                    if (dataLength.HasValue)
                    {
                        mappingBuilder.Append($".HasMaxLength({dataLength})");
                    }

                    mappingBuilder.Append($".IsUnicode({isUnicode})");
                }

                if (isDecimal && dataPrecision.HasValue)
                {
                    if (dataScale.HasValue)
                    {
                        mappingBuilder.Append($".HasPrecision({dataPrecision},{dataScale})");
                    }
                    else
                    {
                        mappingBuilder.Append($".HasPrecision({dataPrecision})");
                    }
                }

                mappingBuilder.AppendLine(";");
            }

            classBuilder.AppendLine(" }");
            classBuilder.AppendLine("}");
            mappingBuilder.AppendLine("});");
            mappingBuilder.AppendLine("return mappingBuilder;");
            mappingBuilder.AppendLine("}");
            mappingBuilder.AppendLine("}");
            mappingBuilder.AppendLine("}");
            return (mapping: mappingBuilder.ToString(), dataObject: classBuilder.ToString());
            Console.WriteLine("Generated Class:");
            Console.WriteLine(classBuilder.ToString());

            Console.WriteLine("EF Core Mappings:");
            Console.WriteLine(mappingBuilder.ToString());
    }
    public (string mapping, string dataObject) GenerateEFMappings(string schema, string tableName,
        string dataObjectNamespacePrefix, string mappingNamespacePrefix, OverrideConfig? overrides)
    {
        using (OracleConnection connection = new OracleConnection(connectionString))
        {
            connection.Open();
            
            DataTable schemaTable =
                connection.GetSchema("Columns", new[] { null, schema.ToUpper(), tableName.ToUpper() });

            StringBuilder classBuilder = new StringBuilder();
            StringBuilder mappingBuilder = new StringBuilder();
            if (overrides?.SchemaNameOverride?.TryGetValue(schema, out var schemaToUse) != true)
            {
                schemaToUse = schema;
            }

            if (overrides?.TableNameOverride?.TryGetValue(tableName, out var tnToUse) != true)
            {
                tnToUse = tableName;
            }

            const string thisFileIsAutoGeneratedByAToolChangesToItWillBeDeleted = """
                                                                             /*
                                                                               This File is auto generated by a Tool.
                                                                               Changes to it will be deleted on run!
                                                                               */
                                                                         """;
            mappingBuilder.AppendLine(thisFileIsAutoGeneratedByAToolChangesToItWillBeDeleted);
            classBuilder.AppendLine(thisFileIsAutoGeneratedByAToolChangesToItWillBeDeleted);
            //TODO: Generated comment and using statements.
            mappingBuilder.AppendLine("using System;");
            mappingBuilder.AppendLine("using System.Collections.Concurrent;");
            mappingBuilder.AppendLine("using System.Data;");
            mappingBuilder.AppendLine("using System.Diagnostics.Contracts;");
            mappingBuilder.AppendLine("using Oracle.ManagedDataAccess.Client;");
            mappingBuilder.AppendLine("using System.Text;");
            mappingBuilder.AppendLine("using Microsoft.EntityFrameworkCore;");
            mappingBuilder.AppendLine();
            mappingBuilder.AppendLine($"using {dataObjectNamespacePrefix}.{schemaToUse};");

            mappingBuilder.AppendLine($"public namespace {mappingNamespacePrefix}.{schemaToUse}");
            mappingBuilder.AppendLine("{");
            mappingBuilder.AppendLine($"public static partial class {schemaToUse}MappingExtensions");
            mappingBuilder.AppendLine("{");
            mappingBuilder.AppendLine($"public static ModelBuilder Map{tnToUse}(this ModelBuilder modelbuilder)");
            mappingBuilder.AppendLine("{");
            mappingBuilder.AppendLine($"modelBuilder.Entity<{tnToUse}>(entity =>");
            mappingBuilder.AppendLine("{");

            classBuilder.AppendLine($"public namespace {dataObjectNamespacePrefix}.{schemaToUse}");
            classBuilder.AppendLine("{");
            classBuilder.AppendLine($"public partial class {tnToUse}");
            classBuilder.AppendLine("{");

            foreach (DataRow row in schemaTable.Rows)
            {
                var columnName = row["COLUMN_NAME"].ToString();
                var oracleType = row["DATATYPE"].ToString();
                var isUnicode = (oracleType == "NVARCHAR2" || oracleType == "NCHAR" || oracleType == "NCLOB");
                var dataType = GetCSharpType(oracleType);
                var dataLength = row["CHAR_LENGTH"] != DBNull.Value
                    ? Convert.ToInt32(row["CHAR_LENGTH"])
                    : default(int?);
                var nullable = row["NULLABLE"].ToString() == "Y";
                var dataPrecision = row["DATA_PRECISION"] != DBNull.Value
                    ? Convert.ToInt32(row["DATA_PRECISION"])
                    : default(int?);
                var dataScale = row["DATA_SCALE"] != DBNull.Value ? Convert.ToInt32(row["DATA_SCALE"]) : default(int?);
                var isDecimal = oracleType == "NUMBER";

                if (nullable)
                {
                    dataType += "?"; // Append question mark to denote nullable type for value types
                }

                classBuilder.AppendLine($"\tpublic {dataType} {columnName} {{ get; set; }}");

                mappingBuilder.AppendLine($"\tentity.Property(e => e.{columnName}).HasColumnName(\"{columnName}\")");
                if (!nullable)
                {
                    mappingBuilder.AppendLine(".IsRequired()");
                }
                if (dataType == "string")
                {
                    if (dataLength.HasValue)
                    {
                        mappingBuilder.Append($".HasMaxLength({dataLength})");
                    }

                    mappingBuilder.Append($".IsUnicode({isUnicode})");
                }

                if (isDecimal && dataPrecision.HasValue)
                {
                    if (dataScale.HasValue)
                    {
                        mappingBuilder.Append($".HasPrecision({dataPrecision},{dataScale})");
                    }
                    else
                    {
                        mappingBuilder.Append($".HasPrecision({dataPrecision})");
                    }
                }

                mappingBuilder.AppendLine(";");
            }

            classBuilder.AppendLine("}");
            classBuilder.AppendLine("}");
            mappingBuilder.AppendLine("});");
            mappingBuilder.AppendLine("return mappingBuilder;");
            mappingBuilder.AppendLine("}");
            mappingBuilder.AppendLine("}");
            mappingBuilder.AppendLine("}");
            return (mapping: mappingBuilder.ToString(), dataObject: classBuilder.ToString());
            Console.WriteLine("Generated Class:");
            Console.WriteLine(classBuilder.ToString());

            Console.WriteLine("EF Core Mappings:");
            Console.WriteLine(mappingBuilder.ToString());
        }
    }

    private string GetCSharpType(string oracleType)
    {
        switch (oracleType)
        {
            case "NUMBER":
                return "decimal";
            case "NVARCHAR2":
            case "NCHAR":
            case "NCLOB":
            case "VARCHAR2":
            case "CHAR":
            case "CLOB":
                return "string";
            case "DATE":
                return "DateTime";
            default:
                throw new NotImplementedException($"Conversion is not implemented for Oracle type '{oracleType}'");
        }
    }
}