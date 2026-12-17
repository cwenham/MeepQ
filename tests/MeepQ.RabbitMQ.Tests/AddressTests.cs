namespace MeepQ.RabbitMQ.Tests;

/// <summary>Reading a broker's address as a pipeline writes it. No broker needed.</summary>
public class AddressTests
{
    [Test]
    [Arguments("amqp://localhost", false, "localhost", 5672, "/", null)]
    [Arguments("amqps://rabbit.example.com", true, "rabbit.example.com", 5671, "/", null)]
    [Arguments("amqp://orders@10.0.0.5:5673/shop", false, "10.0.0.5", 5673, "shop", "orders")]
    [Arguments("amqp://localhost/%2Fspecial", false, "localhost", 5672, "/special", null)]
    public async Task Reads_an_address(string text, bool secure, string host, int port, string virtualHost, string? user)
    {
        await Assert.That(RabbitAddress.TryParse(text, out var address, out var why)).IsTrue().Because(why);
        await Assert.That(address).IsEqualTo(new RabbitAddress(secure, host, port, virtualHost, user));
    }

    [Test]
    public async Task Refuses_a_password_in_the_address()
    {
        await Assert.That(RabbitAddress.TryParse("amqp://meep:secret@localhost", out _, out var why)).IsFalse();
        await Assert.That(why).Contains("secret=");
    }

    [Test]
    [Arguments("http://localhost")]
    [Arguments("localhost")]
    [Arguments("")]
    public async Task Refuses_what_isnt_amqp(string text)
    {
        await Assert.That(RabbitAddress.TryParse(text, out _, out var why)).IsFalse();
        await Assert.That(why).Contains("amqp://");
    }

    [Test]
    public async Task Needs_a_secret_for_any_user_but_guest()
    {
        RabbitAddress.TryParse("amqp://localhost", out var address, out _);
        await Assert.That(RabbitLogin.For(address!, null, null).WhyNot()).IsNull();
        await Assert.That(RabbitLogin.For(address!, "meep", null).WhyNot()).Contains("secret=");
        await Assert.That(RabbitLogin.For(address!, "meep", "rabbit").WhyNot()).IsNull();
    }
}
