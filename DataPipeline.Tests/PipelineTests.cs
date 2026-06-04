using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using DataPipeline.Consumer.Services;
using DataPipeline.Shared.Messages;

namespace DataPipeline.Tests;

public class ValidationServiceTests
{
    private readonly ValidationService _svc = new(NullLogger<ValidationService>.Instance);

    private static RawDataMessage Raw(string source, string payload) => new()
    {
        Source = source,
        Payload = payload
    };

    [Fact]
    public void Validate_DeveRetornarValido_QuandoPayloadCorreto()
    {
        var raw = Raw("sensor-temp", "{\"temp\": 25.5, \"unit\": \"C\"}");
        var (result, error) = _svc.Validate(raw);

        error.Should().BeNull();
        result.Should().NotBeNull();
        result!.Source.Should().Be("sensor-temp");
        result.Data.Should().ContainKey("temp");
    }

    [Fact]
    public void Validate_DeveRetornarErro_QuandoPayloadVazio()
    {
        var raw = Raw("sensor-temp", "");
        var (result, error) = _svc.Validate(raw);

        result.Should().BeNull();
        error.Should().Contain("vazio");
    }

    [Fact]
    public void Validate_DeveRetornarErro_QuandoSourceVazio()
    {
        var raw = Raw("", "{\"temp\": 25}");
        var (result, error) = _svc.Validate(raw);

        result.Should().BeNull();
        error.Should().Contain("Source");
    }

    [Fact]
    public void Validate_DeveRetornarErro_QuandoPayloadInvalido()
    {
        var raw = Raw("sensor-temp", "isso nao e json");
        var (result, error) = _svc.Validate(raw);

        result.Should().BeNull();
        error.Should().NotBeNull();
    }

    [Fact]
    public void Validate_DevePreservarId_DoMensagemOriginal()
    {
        var raw = Raw("api-externa", "{\"value\": 42, \"status\": \"ok\"}");
        var (result, _) = _svc.Validate(raw);

        result!.Id.Should().Be(raw.Id);
        result.CreatedAt.Should().Be(raw.CreatedAt);
    }

    [Fact]
    public void Validate_DeveConverterCamposNumericos()
    {
        var raw = Raw("sensor-umidade", "{\"humidity\": 65, \"unit\": \"%\"}");
        var (result, _) = _svc.Validate(raw);

        result!.Data["humidity"].Should().BeOfType<double>();
    }

    [Fact]
    public void Validate_DeveAceitarMultiplosCampos()
    {
        var raw = Raw("iot-device", "{\"device_id\": 12, \"signal\": -70, \"battery\": 85}");
        var (result, error) = _svc.Validate(raw);

        error.Should().BeNull();
        result!.Data.Should().HaveCount(3);
    }
}

public class EnrichmentServiceTests
{
    private readonly EnrichmentService _svc = new(NullLogger<EnrichmentService>.Instance);

    private static ValidatedDataMessage Validated(string source, Dictionary<string, object> data) => new()
    {
        Source = source,
        Data = data,
        CreatedAt = DateTime.UtcNow.AddMilliseconds(-100),
    };

    [Fact]
    public void Enrich_DeveAdicionarMetadata()
    {
        var msg = Validated("api-externa", new() { ["value"] = 42.0 });
        var result = _svc.Enrich(msg);

        result.Metadata.Should().ContainKey("pipeline_version");
        result.Metadata.Should().ContainKey("category");
        result.Metadata.Should().ContainKey("region");
    }

    [Fact]
    public void Enrich_DeveConverterTemperatura_QuandoSensorTemp()
    {
        var msg = Validated("sensor-temp", new() { ["temp"] = 0.0, ["unit"] = "C" });
        var result = _svc.Enrich(msg);

        result.Data.Should().ContainKey("temp_fahrenheit");
        result.Data.Should().ContainKey("alert");
        ((double)result.Data["temp_fahrenheit"]).Should().BeApproximately(32.0, 0.1);
    }

    [Fact]
    public void Enrich_DeveClassificarAlerta_QuandoTemperaturaAlta()
    {
        var msg = Validated("sensor-temp", new() { ["temp"] = 40.0, ["unit"] = "C" });
        var result = _svc.Enrich(msg);

        result.Data["alert"].Should().Be("HIGH_TEMP");
    }

    [Fact]
    public void Enrich_DeveClassificarConforto_QuandoSensorUmidade()
    {
        var msg = Validated("sensor-umidade", new() { ["humidity"] = 55.0, ["unit"] = "%" });
        var result = _svc.Enrich(msg);

        result.Data.Should().ContainKey("comfort");
        result.Data["comfort"].Should().Be("COMFORTABLE");
    }

    [Fact]
    public void Enrich_DeveClassificarBateria_QuandoIoTDevice()
    {
        var msg = Validated("iot-device", new() { ["device_id"] = 1.0, ["signal"] = -55.0, ["battery"] = 15.0 });
        var result = _svc.Enrich(msg);

        result.Data["battery_status"].Should().Be("CRITICAL");
        result.Data["signal_quality"].Should().Be("EXCELLENT");
    }

    [Fact]
    public void Enrich_DeveCategorizarFonte_Corretamente()
    {
        var env = Validated("sensor-temp", new() { ["temp"] = 20.0 });
        var iot = Validated("iot-device", new() { ["device_id"] = 1.0 });
        var ext = Validated("api-externa", new() { ["value"] = 1.0 });

        _svc.Enrich(env).Metadata["category"].Should().Be("environmental");
        _svc.Enrich(iot).Metadata["category"].Should().Be("iot");
        _svc.Enrich(ext).Metadata["category"].Should().Be("external");
    }

    [Fact]
    public void Enrich_DevePreservarDadosOriginais()
    {
        var msg = Validated("api-externa", new() { ["value"] = 99.0, ["status"] = "ok" });
        var result = _svc.Enrich(msg);

        result.Data.Should().ContainKey("value");
        result.Data.Should().ContainKey("status");
        result.Id.Should().Be(msg.Id);
    }
}
