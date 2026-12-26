FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY NuGet.config .
COPY src/OrderContracts/OrderContracts.csproj src/OrderContracts/
COPY src/OrderData/OrderData.csproj src/OrderData/
COPY src/OrderWorker/OrderWorker.csproj src/OrderWorker/
RUN dotnet restore src/OrderWorker/OrderWorker.csproj

COPY src/OrderContracts/ src/OrderContracts/
COPY src/OrderData/ src/OrderData/
COPY src/OrderWorker/ src/OrderWorker/
RUN dotnet publish src/OrderWorker/OrderWorker.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS final
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "OrderWorker.dll"]
