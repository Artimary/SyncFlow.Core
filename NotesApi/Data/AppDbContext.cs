using Microsoft.EntityFrameworkCore;
using NotesApi.Models;

namespace NotesApi.Data
{
    public class AppDbContext : DbContext
    {
        public AppDbContext(DbContextOptions<AppDbContext> options) : base(options) { }

        public DbSet<Note> Notes => Set<Note>();
        public DbSet<NoteVersion> NoteVersions => Set<NoteVersion>();
        public DbSet<Resident> Residents => Set<Resident>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            // Конфигурация отношений
            modelBuilder.Entity<NoteVersion>()
                .HasOne(nv => nv.Note)
                .WithMany()
                .HasForeignKey(nv => nv.NoteId)
                .OnDelete(DeleteBehavior.Cascade);

            modelBuilder.Entity<Resident>()
                .HasIndex(r => r.Id)
                .IsUnique();
        }
    }
}