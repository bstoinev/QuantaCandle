using System.Threading.Channels;
using System.Reflection;

using LogMachina;

using Moq;

using QuantaCandle.Core.Trading;
using QuantaCandle.Exchange.Binance;

namespace QuantaCandle.Infra.Tests.Exchange;

/// <summary>
/// Verifies Binance live trade source buffering and cancellation behavior.
/// </summary>
public sealed class BinanceTradeSourceTests
{
    [Fact]
    public async Task DiagnosticsReportsOnlySuccessfulConnectionsAndReconnects()
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cancellation.CancelAfter(TimeSpan.FromSeconds(10));
        using var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (System.Net.IPEndPoint)listener.LocalEndpoint;
        var firstConnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var diagnostics = new Mock<ITradeRecorderDiagnostics>();
        diagnostics.SetupGet(value => value.Enabled).Returns(true);
        diagnostics.Setup(value => value.Write(It.IsAny<string>(), It.IsAny<object?>(), It.IsAny<Exception?>()))
            .Callback<string, object?, Exception?>((eventName, details, error) =>
            {
                if (eventName == "CONNECTED")
                {
                    firstConnected.TrySetResult();
                }
                else if (eventName == "RECONNECTED")
                {
                    reconnected.TrySetResult();
                }
            });
        var source = new BinanceTradeSource(new BinanceTradeSourceOptions($"ws://127.0.0.1:{endpoint.Port}",
            TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(10), 1024), CreateLogMoq().Object, diagnostics.Object);
        await using var trades = source.GetLiveTrades(Instrument.Parse("BTC-USDT"), cancellation.Token).GetAsyncEnumerator(cancellation.Token);
        var pendingTrade = trades.MoveNextAsync().AsTask();
        using (var first = await listener.AcceptTcpClientAsync(cancellation.Token))
        {
            await AcceptHandshake(first);
            await firstConnected.Task.WaitAsync(cancellation.Token);
        }

        using var second = await listener.AcceptTcpClientAsync(cancellation.Token);
        await AcceptHandshake(second);
        await reconnected.Task.WaitAsync(cancellation.Token);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pendingTrade);
        diagnostics.Verify(value => value.Write("CONNECTED", It.IsAny<object?>(), null), Times.Once);
        diagnostics.Verify(value => value.Write("RECONNECTED", It.IsAny<object?>(), null), Times.Once);

        async Task AcceptHandshake(System.Net.Sockets.TcpClient client)
        {
            var stream = client.GetStream();
            using var reader = new StreamReader(stream, System.Text.Encoding.ASCII, leaveOpen: true);
            string? key = null;
            while (await reader.ReadLineAsync(cancellation.Token) is { Length: > 0 } line)
            {
                if (line.StartsWith("Sec-WebSocket-Key:", StringComparison.OrdinalIgnoreCase))
                {
                    key = line.Split(':', 2)[1].Trim();
                }
            }

            Assert.NotNull(key);
            var hash = System.Security.Cryptography.SHA1.HashData(System.Text.Encoding.ASCII.GetBytes(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"));
            var response = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "
                + Convert.ToBase64String(hash) + "\r\n\r\n";
            await stream.WriteAsync(System.Text.Encoding.ASCII.GetBytes(response), cancellation.Token);
        }
    }

    [Fact]
    public void LiveTradeMappingCarriesBuyerIsMakerFromWebSocketMessage()
    {
        var makerTrade = MapTrade("""{"e":"trade","E":1773352785119,"s":"BTCUSDT","t":31156021,"p":"70301.03000000","q":"0.00692000","T":1773352785118,"m":true}""");
        var takerTrade = MapTrade("""{"e":"trade","E":1773352785120,"s":"BTCUSDT","t":31156022,"p":"70301.04000000","q":"0.00792000","T":1773352785119,"m":false}""");

        Assert.True(makerTrade.BuyerIsMaker);
        Assert.False(takerTrade.BuyerIsMaker);
    }

    [Fact]
    public async Task GetLiveTradesBlocksProducerAfterOneBufferedTrade()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var producerReachedThirdWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producerCompletedSecondWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producerCompletedThirdWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = CreateSource(async (_, writer, cancellationToken) =>
        {
            await writer.WriteAsync(CreateTrade("1"), cancellationToken).ConfigureAwait(false);
            await writer.WriteAsync(CreateTrade("2"), cancellationToken).ConfigureAwait(false);
            producerCompletedSecondWrite.TrySetResult();

            producerReachedThirdWrite.TrySetResult();
            await writer.WriteAsync(CreateTrade("3"), cancellationToken).ConfigureAwait(false);
            producerCompletedThirdWrite.TrySetResult();
            writer.TryComplete();
        });
        await using var enumerator = source.GetLiveTrades(Instrument.Parse("BTC-USDT"), cancellationToken).GetAsyncEnumerator(cancellationToken);

        Assert.True(await enumerator.MoveNextAsync().AsTask());
        Assert.Equal("1", enumerator.Current.Key.TradeId);

        await producerCompletedSecondWrite.Task;
        await producerReachedThirdWrite.Task;

        Assert.False(producerCompletedThirdWrite.Task.IsCompleted);

        Assert.True(await enumerator.MoveNextAsync().AsTask());
        Assert.Equal("2", enumerator.Current.Key.TradeId);

        await producerCompletedThirdWrite.Task;

        Assert.True(await enumerator.MoveNextAsync().AsTask());
        Assert.Equal("3", enumerator.Current.Key.TradeId);
        Assert.False(await enumerator.MoveNextAsync().AsTask());
    }

    [Fact]
    public async Task GetLiveTradesPropagatesCancellationToProducer()
    {
        var producerObservedCancellation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var source = CreateSource(async (_, writer, cancellationToken) =>
        {
            await writer.WriteAsync(CreateTrade("1"), cancellationToken).ConfigureAwait(false);

            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                producerObservedCancellation.TrySetResult();
            }
            finally
            {
                writer.TryComplete();
            }
        });
        await using var enumerator = source.GetLiveTrades(Instrument.Parse("BTC-USDT"), cancellationTokenSource.Token).GetAsyncEnumerator(cancellationTokenSource.Token);

        Assert.True(await enumerator.MoveNextAsync().AsTask());
        Assert.Equal("1", enumerator.Current.Key.TradeId);

        cancellationTokenSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => enumerator.MoveNextAsync().AsTask());
        await producerObservedCancellation.Task;
    }

    private static BinanceTradeSource CreateSource(Func<Instrument, ChannelWriter<TradeInfo>, CancellationToken, Task> tradeProducer)
    {
        var result = new BinanceTradeSource(
            new BinanceTradeSourceOptions(
                BaseWebSocketUrl: "wss://unit-test.invalid",
                InitialReconnectDelay: TimeSpan.FromMilliseconds(10),
                MaxReconnectDelay: TimeSpan.FromMilliseconds(20),
                ReceiveBufferSize: 1024),
            CreateLogMoq().Object,
            tradeProducer);
        return result;
    }

    private static Mock<ILogMachina<BinanceTradeSource>> CreateLogMoq()
    {
        var result = new Mock<ILogMachina<BinanceTradeSource>>();
        return result;
    }

    private static TradeInfo CreateTrade(string tradeId)
    {
        var key = new TradeKey(new ExchangeId("Binance"), Instrument.Parse("BTC-USDT"), tradeId);
        var result = new TradeInfo(key, new DateTimeOffset(2026, 3, 11, 12, 0, 0, TimeSpan.Zero), 50_000m, 0.001m, buyerIsMaker: false);
        return result;
    }

    private static TradeInfo MapTrade(string json)
    {
        var instrument = Instrument.Parse("BTC-USDT");
        var dtoType = typeof(BinanceTradeSource).Assembly.GetType("QuantaCandle.Exchange.Binance.BinanceTradeMessageDto");
        Assert.NotNull(dtoType);

        var tryDeserializeMethod = typeof(BinanceTradeSource).GetMethod("TryDeserializeTrade", BindingFlags.NonPublic | BindingFlags.Static);
        Assert.NotNull(tryDeserializeMethod);

        var arguments = new object?[] { json, null };
        var dto = tryDeserializeMethod.Invoke(null, arguments);
        Assert.NotNull(dto);

        var mapMethod = typeof(BinanceTradeSource).GetMethod("Map", BindingFlags.NonPublic | BindingFlags.Static);
        Assert.NotNull(mapMethod);

        var result = Assert.IsType<TradeInfo>(mapMethod.Invoke(null, [dto, instrument]));
        return result;
    }
}
