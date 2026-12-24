# syntax=docker/dockerfile:1
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/OrderFlow.Consumer/OrderFlow.Consumer.csproj src/OrderFlow.Consumer/
RUN dotnet restore src/OrderFlow.Consumer/OrderFlow.Consumer.csproj
COPY src/OrderFlow.Consumer/ src/OrderFlow.Consumer/
RUN dotnet publish src/OrderFlow.Consumer/OrderFlow.Consumer.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
WORKDIR /app
COPY --from=build /app ./
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["dotnet", "OrderFlow.Consumer.dll"]
