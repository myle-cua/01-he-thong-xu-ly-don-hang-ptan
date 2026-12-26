FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY NuGet.config .
COPY src/OrderContracts/OrderContracts.csproj src/OrderContracts/
COPY src/OrderData/OrderData.csproj src/OrderData/
COPY src/OrderApi/OrderApi.csproj src/OrderApi/
RUN dotnet restore src/OrderApi/OrderApi.csproj

COPY src/OrderContracts/ src/OrderContracts/
COPY src/OrderData/ src/OrderData/
COPY src/OrderApi/ src/OrderApi/
RUN dotnet publish src/OrderApi/OrderApi.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app
EXPOSE 8080
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "OrderApi.dll"]
