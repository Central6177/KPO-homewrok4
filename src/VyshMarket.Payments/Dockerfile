FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/VyshMarket.Payments/VyshMarket.Payments.csproj src/VyshMarket.Payments/
RUN dotnet restore src/VyshMarket.Payments/VyshMarket.Payments.csproj

COPY src/VyshMarket.Payments/ src/VyshMarket.Payments/
RUN dotnet publish src/VyshMarket.Payments/VyshMarket.Payments.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app

ENV ASPNETCORE_URLS=http://+:8082
EXPOSE 8082

COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "VyshMarket.Payments.dll"]
