using FluentAssertions;
using Moq;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public class SyncEnginePullTests
{
    [Fact]
    public async Task PullAndApplyAsync_Should_Pull_From_Peer_And_Add_New_Entity()
    {
        // Arrange
        var log = new Mock<IChangeLogStore>();
        var adapter = new Mock<IEntityAdapter<SyncEntity>>();
        var resolver = new Mock<IConflictResolver<SyncEntity>>();
        var transport = new Mock<ISyncTransport>();

        var peer = new Uri("http://agent1:8080");
        var now = DateTime.UtcNow;

        var incoming = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 1,
            Payload = """{"title":"from-agent1"}""",
            UpdatedAt = now,
            IsDeleted = false
        };

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Changes = new List<SyncEntity> { incoming }
        };

        log.Setup(x => x.GetCursorAsync(peer.ToString(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((SyncCursor?)null);

        transport.Setup(x => x.PullAsync(peer, null, It.IsAny<CancellationToken>()))
                 .ReturnsAsync(batch);

        adapter.Setup(x => x.GetByIdAsync(incoming.Id)).ReturnsAsync((SyncEntity?)null);
        resolver.Setup(x => x.Resolve(null, incoming)).Returns(incoming);

        var sut = new SyncEngine<SyncEntity>(
            log.Object, adapter.Object, resolver.Object, transport.Object, "agent2");

        // Act
        var applied = await sut.PullAndApplyAsync(peer);

        // Assert
        applied.Should().Be(1);
        adapter.Verify(x => x.AddAsync(It.Is<SyncEntity>(e => e.Id == incoming.Id)), Times.Once);
        log.Verify(x => x.SetCursorAsync(peer.ToString(), It.IsAny<SyncCursor>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task PullAndApplyAsync_Should_Update_When_Local_Exists()
    {
        // Arrange
        var log = new Mock<IChangeLogStore>();
        var adapter = new Mock<IEntityAdapter<SyncEntity>>();
        var resolver = new Mock<IConflictResolver<SyncEntity>>();
        var transport = new Mock<ISyncTransport>();

        var peer = new Uri("http://agent1:8080");
        var since = DateTime.UtcNow.AddMinutes(-10);

        var local = new SyncEntity
        {
            Id = Guid.NewGuid(),
            TypeName = "TaskItem",
            SchemaVersion = 1,
            Payload = """{"title":"local"}""",
            UpdatedAt = since
        };

        var incoming = new SyncEntity
        {
            Id = local.Id,
            TypeName = "TaskItem",
            SchemaVersion = 1,
            Payload = """{"title":"incoming"}""",
            UpdatedAt = DateTime.UtcNow
        };

        var resolved = incoming;

        log.Setup(x => x.GetCursorAsync(peer.ToString(), It.IsAny<CancellationToken>()))
           .ReturnsAsync(new SyncCursor { LastSyncTime = since });

        transport.Setup(x => x.PullAsync(peer, since, It.IsAny<CancellationToken>()))
                 .ReturnsAsync(new ChangeBatch
                 {
                     Id = Guid.NewGuid(),
                     Changes = new List<SyncEntity> { incoming }
                 });

        adapter.Setup(x => x.GetByIdAsync(local.Id)).ReturnsAsync(local);
        resolver.Setup(x => x.Resolve(local, incoming)).Returns(resolved);

        var sut = new SyncEngine<SyncEntity>(
            log.Object, adapter.Object, resolver.Object, transport.Object, "agent2");

        // Act
        var applied = await sut.PullAndApplyAsync(peer);

        // Assert
        applied.Should().Be(1);
        adapter.Verify(x => x.UpdateAsync(It.Is<SyncEntity>(e => e.Id == local.Id && e.Payload.Contains("incoming"))), Times.Once);
    }

    [Fact]
    public async Task PullAndApplyAsync_Should_ApplyIncomingChanges_FromTransport_AndUpdateCursor()
    {
        // Arrange (Agent2 pulls from Agent1)
        var peer = new Uri("http://agent1:8080");
        var incoming = new TestEntity
        {
            Id = Guid.NewGuid(),
            IsDeleted = false,
            Name = "Task from Agent1"
        };

        var batch = new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Changes = new List<SyncEntity> { incoming }
        };

        var log = new Mock<IChangeLogStore>();
        var adapter = new Mock<IEntityAdapter<TestEntity>>();
        var resolver = new Mock<IConflictResolver<TestEntity>>();
        var transport = new Mock<ISyncTransport>();

        log.Setup(x => x.GetCursorAsync(peer.ToString(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((SyncCursor?)null);

        transport.Setup(x => x.PullAsync(peer, null, It.IsAny<CancellationToken>()))
                 .ReturnsAsync(batch);

        log.Setup(x => x.HasAppliedAsync(batch.Id, It.IsAny<CancellationToken>()))
           .ReturnsAsync(false);

        adapter.Setup(x => x.GetByIdAsync(incoming.Id))
               .ReturnsAsync((TestEntity?)null);

        resolver.Setup(x => x.Resolve(null, It.Is<TestEntity>(e => e.Id == incoming.Id)))
                .Returns((TestEntity? _, TestEntity remote) => remote);

        adapter.Setup(x => x.AddAsync(It.Is<TestEntity>(e => e.Id == incoming.Id)))
               .Returns(Task.CompletedTask);

        log.Setup(x => x.MarkDeliveredAsync(batch.Id, It.IsAny<CancellationToken>()))
           .Returns(Task.CompletedTask);

        log.Setup(x => x.SaveBatchAsync(batch, It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask); 

        log.Setup(x => x.SetCursorAsync(
                peer.ToString(),
                It.IsAny<SyncCursor>(),
                It.IsAny<CancellationToken>()))
           .Returns(Task.CompletedTask);

        var engine = new SyncEngine<TestEntity>(
            log.Object,
            adapter.Object,
            resolver.Object,
            transport.Object,
            agentId: "agent2");

        // Act
        var applied = await engine.PullAndApplyAsync(peer);

        // Assert
        applied.Should().Be(1);

        transport.Verify(x => x.PullAsync(peer, null, It.IsAny<CancellationToken>()), Times.Once);
        adapter.Verify(x => x.AddAsync(It.Is<TestEntity>(e => e.Id == incoming.Id)), Times.Once);
        log.Verify(x => x.SetCursorAsync(peer.ToString(), It.IsAny<SyncCursor>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task PullAndApplyAsync_Should_Fetch_UnknownSchema_And_Save_Entity()
    {
        // Arrange
        var peer = new Uri("http://agent1:8080");
        var batchId = Guid.NewGuid();
        var entityId = Guid.NewGuid();

        var incoming = new SyncEntity
        {
            Id = entityId,
            TypeName = "TaskItem",
            SchemaVersion = 2,
            Payload = """{"title":"t1","priority":"high"}""",
            UpdatedAt = DateTime.UtcNow
        };

        var batch = new ChangeBatch { Id = batchId, Changes = new List<SyncEntity> { incoming } };

        var log = new Mock<IChangeLogStore>();
        var adapter = new Mock<IEntityAdapter<SyncEntity>>();
        var resolver = new Mock<IConflictResolver<SyncEntity>>();
        var transport = new Mock<ISyncTransport>();
        var schemaManager = new Mock<ISchemaManager>();
        var mapper = new Mock<IDynamicEntityMapper>();

        log.Setup(x => x.GetCursorAsync(peer.ToString(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((SyncCursor?)null);

        transport.Setup(x => x.PullAsync(peer, null, It.IsAny<CancellationToken>()))
            .ReturnsAsync(batch);

        transport
            .Setup(x => x.GetSchemaAsync(peer, "TaskItem", 2, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new SchemaDefinition { TypeName = "TaskItem", Version = 2 });

        adapter.Setup(x => x.GetByIdAsync(entityId)).ReturnsAsync((SyncEntity?)null);
        resolver.Setup(x => x.Resolve(null, incoming)).Returns(incoming);
        adapter.Setup(x => x.AddAsync(It.IsAny<SyncEntity>())).Returns(Task.CompletedTask);

        var sut = new SyncEngine<SyncEntity>(
            log.Object, adapter.Object, resolver.Object, transport.Object, "agent2", schemaManager.Object, mapper.Object);

        // Act
        var applied = await sut.PullAndApplyAsync(peer);

        // Assert
        applied.Should().Be(1);
        transport.Verify(x => x.GetSchemaAsync(peer, "TaskItem", 2, It.IsAny<CancellationToken>()), Times.Once);
        adapter.Verify(x => x.AddAsync(It.Is<SyncEntity>(e => e.Id == entityId)), Times.Once);
    }

    public sealed record TestEntity : SyncEntity
    {
        public string? Name { get; init; }
    }
}