FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/VyshMarket.Orders/VyshMarket.Orders.csproj src/VyshMarket.Orders/
RUN dotnet restore src/VyshMarket.Orders/VyshMarket.Orders.csproj

COPY src/VyshMarket.Orders/ src/VyshMarket.Orders/
RUN dotnet publish src/VyshMarket.Orders/VyshMarket.Orders.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app

ENV ASPNETCORE_URLS=http://+:8081
EXPOSE 8081

COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "VyshMarket.Orders.dll"]
