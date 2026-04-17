namespace ProcessingSystem
{
    class EntryPoint
    {
        static readonly object logLocker = new();

        static async Task Main(string[] args)
        {
            (int workerCount, int maxQueueSize, List<Job> jobs) data = ProcessingSystem.LoadData();
            ProcessingSystem processingSystem = new ProcessingSystem(data.workerCount, data.maxQueueSize);
            string logPath = Path.Combine(AppContext.BaseDirectory, "log.txt");

            processingSystem.JobCompleted += (job, result) =>
            {
                string line = $"{DateTime.Now:O} COMPLETED {job.Id} Result={result}{Environment.NewLine}";
                Console.WriteLine(line);
                lock (logLocker)
                {
                    File.AppendAllText(logPath, line);
                }
            };

            processingSystem.JobAborted += (job) =>
            {
                string line = $"{DateTime.Now:O} FAILED {job.Id}{Environment.NewLine}";
                Console.WriteLine(line);
                lock (logLocker)
                {
                    File.AppendAllText(logPath, line);
                }
            };

            processingSystem.Run();

            foreach (Job job in data.jobs)
            {
                try
                {
                    processingSystem.Submit(job);
                }
                catch
                {
                    Console.WriteLine("Job Priority Queue is already full");
                }
            }

            for (int i = 0; i < processingSystem.workerCount; i++)
            {
                _ = Task.Run(async () =>
                {
                    Random rnd = new();

                    while (true)
                    {
                        await Task.Delay(rnd.Next(500, 1500));

                        var job = GenerateRandomJob(rnd);

                        try
                        {
                            processingSystem.Submit(job);
                        }
                        catch
                        {
                            Console.WriteLine("Job Priority Queue is already full");
                        }
                    }
                });
            }
            await Task.Delay(Timeout.Infinite);
        }

        static Job GenerateRandomJob(Random rnd)
        {
            if (rnd.Next(2) == 0)
            {
                return new Job
                {
                    Id = Guid.NewGuid(),
                    Type = JobType.IO,
                    Payload = $"delay:{rnd.Next(500, 5000)}",

                    Priority = rnd.Next(1, 5)
                };
            }
            else
            {
                return new Job
                {
                    Id = Guid.NewGuid(),
                    Type = JobType.Prime,
                    Payload = $"numbers:{rnd.Next(5000, 20000)},threads:{rnd.Next(1, 8)}",
                    Priority = rnd.Next(1, 5)
                };
            }
        }
    }
}