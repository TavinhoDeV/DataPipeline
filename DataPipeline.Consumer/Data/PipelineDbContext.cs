using Microsoft.EntityFrameworkCore;
using DataPipeline.Consumer.Models;

namespace DataPipeline.Consumer.Data;

public class PipelineDbContext : DbContext
{
    public PipelineDbContext(DbContextOptions<PipelineDbContext> options) : base(options) { }

    public DbSet<ProcessedRecord> ProcessedRecords { get; set; }
}
