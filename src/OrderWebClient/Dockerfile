FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY NuGet.config .
COPY src/OrderWebClient/OrderWebClient.csproj src/OrderWebClient/
RUN dotnet restore src/OrderWebClient/OrderWebClient.csproj

COPY src/OrderWebClient/ src/OrderWebClient/
RUN dotnet publish src/OrderWebClient/OrderWebClient.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app
EXPOSE 8080
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "OrderWebClient.dll"]
