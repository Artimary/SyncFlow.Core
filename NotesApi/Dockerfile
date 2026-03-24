FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src

# Копируем файлы проектов
COPY ["NotesApi/NotesApi.csproj", "NotesApi/"]
COPY ["SyncFlow.Core/SyncFlow.Core.csproj", "SyncFlow.Core/"]

# Restore
RUN dotnet restore "NotesApi/NotesApi.csproj" --source https://api.nuget.org/v3/index.json

# Копируем весь исходный код (включая миграции!)
COPY ["NotesApi/", "NotesApi/"]
COPY ["SyncFlow.Core/", "SyncFlow.Core/"]

# Сборка
WORKDIR "/src/NotesApi"
RUN dotnet build "NotesApi.csproj" -c Release -o /app/build

# Публикация
RUN dotnet publish "NotesApi.csproj" -c Release -o /app/publish /p:UseAppHost=false

# Runtime образ
FROM mcr.microsoft.com/dotnet/aspnet:9.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .

# Создание директории для синхронизации
RUN mkdir -p /app/SyncData

EXPOSE 8080
ENTRYPOINT ["dotnet", "NotesApi.dll"]