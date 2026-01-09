using gRPCClient.Models;
using Microsoft.AspNetCore.Mvc;
using System.Diagnostics;
using Grpc.Net.Client;
using Stavnic_Adrian_gRPCService;
using System.Threading;
using Grpc.Core;

namespace gRPCClient.Controllers
{
    public class HomeController : Controller
    {
        public IActionResult Index()
        {
            return View();
        }

        public IActionResult Privacy()
        {
            return View();
        }

        [ResponseCache(Duration = 0, Location = ResponseCacheLocation.None, NoStore = true)]
        public IActionResult Error()
        {
            return View(new ErrorViewModel { RequestId = Activity.Current?.Id ?? HttpContext.TraceIdentifier });
        }

        public async Task<IActionResult> Unary(int id)
        {
            if (id <= 0) id = 1;

            var channel = GrpcChannel.ForAddress("https://localhost:7043");  //7297
            var client = new Greeter.GreeterClient(channel);
            var reply = await client.SendStatusAsync(new SRequest { No = id });
            return View("ShowStatus", (object)ChangetoDictionary(reply));
        }

        private Dictionary<string, string>ChangetoDictionary(SResponse response)
        {
            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            foreach (StatusInfo status in response.StatusInfo)
                statusDict.Add(status.Author, status.Description);
            return statusDict;
        }

        public async Task<IActionResult> ServerStreaming(int id)
        {
            var channel = GrpcChannel.ForAddress("https://localhost:7043");
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();

            var cts = new CancellationTokenSource();
            cts.CancelAfter(TimeSpan.FromSeconds(5));

            using(var call = client.SendStatusSS(new SRequest { No = id }, cancellationToken: cts.Token))
            {
                try
                {
                    await foreach(var message in call.ResponseStream.ReadAllAsync())
                    {
                        if(message.StatusInfo.Count > 0)
                            statusDict.Add(message.StatusInfo[0].Author, message.StatusInfo[0].Description);
                    }
                }
                catch(RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.Cancelled)
                {
                    //Log Stream cancelled
                }
            }

            return View("ShowStatus", (object)statusDict);
        }

        public async Task<IActionResult> ClientStreaming(string ids)
        {
            int[] statusNumbers = string.IsNullOrEmpty(ids)
                ? new int[] { 1 } : ids.Split(',').Select(int.Parse).ToArray();

            var channel = GrpcChannel.ForAddress("https://localhost:7043");
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            //int[] statuses = { 3, 2, 4 };

            using (var call = client.SendStatusCS())
            {
                foreach (var sT in statusNumbers)
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }
                await call.RequestStream.CompleteAsync();

                SResponse sRes = await call.ResponseAsync;

                foreach (StatusInfo status in sRes.StatusInfo)
                {
                    statusDict.Add(status.Author, status.Description);
                }

                return View("ShowStatus", (object)statusDict);
            }
        }

        public async Task<IActionResult> BiDirectionalStreaming(string ids)
        {
            int[] statusNumbers = string.IsNullOrEmpty(ids)
                ? new int[] { 1 } : ids.Split(',').Select(int.Parse).ToArray();

            var channel = GrpcChannel.ForAddress("https://localhost:7043");
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();

            using (var call = client.SendStatusBD())
            {
                var responseReaderTask = Task.Run(async () =>
                {
                    while(await call.ResponseStream.MoveNext())
                    {
                        var response = call.ResponseStream.Current;
                        foreach (StatusInfo status in response.StatusInfo)
                            statusDict.Add(status.Author, status.Description);
                    }
                });

                //int[] statusNo = { 3, 2, 4 };
                foreach(var sT in statusNumbers)
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }

                await call.RequestStream.CompleteAsync();
                await responseReaderTask;
            }

            return View("ShowStatus", (object)statusDict);
        }
    }
}
