FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/VyshMarket.Gateway/VyshMarket.Gateway.csproj src/VyshMarket.Gateway/
RUN dotnet restore src/VyshMarket.Gateway/VyshMarket.Gateway.csproj

COPY src/VyshMarket.Gateway/ src/VyshMarket.Gateway/
RUN dotnet publish src/VyshMarket.Gateway/VyshMarket.Gateway.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app

ENV ASPNETCORE_URLS=http://+:8080
ENV ORDERS_SERVICE_URL=http://orders-service:8081
ENV PAYMENTS_SERVICE_URL=http://payments-service:8082
EXPOSE 8080

COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "VyshMarket.Gateway.dll"]
