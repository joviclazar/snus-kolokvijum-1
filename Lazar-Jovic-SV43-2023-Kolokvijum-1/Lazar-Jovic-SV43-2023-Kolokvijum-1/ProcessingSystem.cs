using System;
using System.Diagnostics;
using System.Net.Sockets;
using System.Xml.Linq;

namespace ProcessingSystem
{
    class ProcessingSystem
    {
        public PriorityQueue<Job, int> priorityQueue { get; set; }
        object locker;
        object reportLocker;
        SemaphoreSlim signal;
        HashSet<Guid> executed;
        Dictionary<Guid, Job> allJobs;
        Dictionary<JobType, Func<Job, Task<int>>> handlers;
        public int maxQueueSize;
        public int workerCount;
        Dictionary<Guid, TaskCompletionSource<int>> completions;
        List<JobExecutionInfo> executionHistory;
        int reportCounter;

        public event Action<Job, int> JobCompleted;
        public event Action<Job> JobFailed;
        public event Action<Job> JobAborted;

        public ProcessingSystem(int workerCount, int maxQueueSize)
        {
            priorityQueue = new PriorityQueue<Job, int>();
            locker = new();
            reportLocker = new();
            signal = new SemaphoreSlim(0);
            executed = new HashSet<Guid>();
            allJobs = new Dictionary<Guid, Job>();
            handlers = new Dictionary<JobType, Func<Job, Task<int>>>();
            this.workerCount = workerCount;
            this.maxQueueSize = maxQueueSize;
            completions = new();
            executionHistory = new();
            reportCounter = 0;

            handlers[JobType.Prime] = job => PrimeHandler(job);
            handlers[JobType.IO] = job => IOHandler(job);
        }

        public void Run()
        {
            for (int i = 0; i < this.workerCount; i++)
                Task.Run(WorkerLoop);

            Task.Run(ReportLoop);
        }

        public JobHandle Submit(Job job)
        {
            TaskCompletionSource<int> tcs = new();

            lock (locker)
            {
                if (priorityQueue.Count >= maxQueueSize)
                    throw new InvalidOperationException("Queue is full");

                if (allJobs.ContainsKey(job.Id))
                    throw new InvalidOperationException("Duplicate job");

                allJobs[job.Id] = job;
                completions[job.Id] = tcs;

                priorityQueue.Enqueue(job, job.Priority);
            }

            signal.Release();

            return new JobHandle
            {
                Id = job.Id,
                Result = tcs.Task
            };
        }

        public IEnumerable<Job> GetTopJobs(int n)
        {
            lock (locker)
            {
                return priorityQueue.UnorderedItems
                    .Select(x => x.Element)
                    .OrderBy(j => j.Priority)
                    .Take(n)
                    .ToList();
            }
        }

        public Job GetJob(Guid id)
        {
            lock (locker)
            {
                return allJobs.TryGetValue(id, out var job) ? job : null;
            }
        }

        private async Task<int> PrimeHandler(Job job)
        {
            var parts = job.Payload.Split(',');

            int max = int.Parse(parts[0].Split(':')[1].Replace("_", ""));
            int threadCount = int.Parse(parts[1].Split(':')[1]);

            threadCount = Math.Clamp(threadCount, 1, 8);

            return await Task.Run(() => CountPrimesParallel(max, threadCount));
        }

        private int CountPrimesParallel(int max, int threads)
        {
            int count = 0;
            int range = max / threads;

            Parallel.For(0, threads, new ParallelOptions { MaxDegreeOfParallelism = threads }, i =>
            {
                int start = i * range + 1;
                int end = (i == threads - 1) ? max : start + range;

                int local = 0;
                for (int n = start; n <= end; n++)
                {
                    if (IsPrime(n))
                        local++;
                }

                Interlocked.Add(ref count, local);
            });

            return count;
        }

        private bool IsPrime(int n)
        {
            if (n < 2) return false;
            if (n == 2) return true;
            if (n % 2 == 0) return false;

            for (int i = 3; i * i <= n; i += 2)
                if (n % i == 0)
                    return false;

            return true;
        }

        private async Task<int> IOHandler(Job job)
        {
            int delay = int.Parse(
                job.Payload
                   .Split(':')[1]
                   .Replace("_", "")
            );

            await Task.Delay(delay);

            return Random.Shared.Next(0, 101);
        }

        async Task WorkerLoop()
        {
            while (true)
            {
                await signal.WaitAsync();

                Job job;

                lock (locker)
                {
                    if (priorityQueue.Count == 0)
                        continue;

                    job = priorityQueue.Dequeue();

                    if (executed.Contains(job.Id))
                        continue;

                    executed.Add(job.Id);
                }

                Stopwatch stopwatch = Stopwatch.StartNew();
                int retries = 0;
                bool success = false;
                int result = 0;

                while (retries < 3 && !success)
                {
                    try
                    {
                        var workTask = handlers[job.Type](job);

                        if (await Task.WhenAny(workTask, Task.Delay(2000)) == workTask)
                        {
                            result = await workTask;
                            success = true;
                        }
                        else
                        {
                            retries++;
                        }
                    }
                    catch
                    {
                        retries++;
                    }
                }
                stopwatch.Stop();

                TaskCompletionSource<int> tcs;

                lock (locker)
                {
                    tcs = completions[job.Id];
                }

                if (success)
                {
                    tcs.SetResult(result);
                    RegisterExecution(job.Type, true, stopwatch.Elapsed.TotalMilliseconds);
                    JobCompleted?.Invoke(job, result);
                }
                else
                {
                    tcs.TrySetCanceled();
                    RegisterExecution(job.Type, false, stopwatch.Elapsed.TotalMilliseconds);
                    JobFailed?.Invoke(job);
                    JobAborted?.Invoke(job);
                }
            }
        }

        private void RegisterExecution(JobType type, bool success, double durationMs)
        {
            lock (reportLocker)
            {
                executionHistory.Add(new JobExecutionInfo
                {
                    Type = type,
                    IsSuccess = success,
                    DurationMs = durationMs,
                    CompletedAt = DateTime.Now
                });
            }
        }

        private async Task ReportLoop()
        {
            while (true)
            {
                await Task.Delay(TimeSpan.FromSeconds(3));
                WriteReport();
            }
        }

        private void WriteReport()
        {
            List<JobExecutionInfo> snapshot;

            lock (reportLocker)
            {
                snapshot = executionHistory.ToList();
            }

            var executedByType = snapshot
                .Where(x => x.IsSuccess)
                .GroupBy(x => x.Type)
                .OrderBy(g => g.Key)
                .Select(g => new
                {
                    Type = g.Key,
                    Count = g.Count()
                })
                .ToList();

            var avgExecutionByType = snapshot
                .Where(x => x.IsSuccess)
                .GroupBy(x => x.Type)
                .OrderBy(g => g.Key)
                .Select(g => new
                {
                    Type = g.Key,
                    AverageMs = g.Average(x => x.DurationMs)
                })
                .ToList();

            var failedByType = snapshot
                .Where(x => !x.IsSuccess)
                .GroupBy(x => x.Type)
                .OrderBy(g => g.Key)
                .Select(g => new
                {
                    Type = g.Key,
                    Count = g.Count()
                })
                .ToList();

            XDocument report = new XDocument(
                new XElement("Report",
                    new XAttribute("GeneratedAt", DateTime.Now.ToString("O")),
                    new XElement("ExecutedJobsByType",
                        executedByType.Select(item =>
                            new XElement("Type",
                                new XAttribute("Name", item.Type),
                                new XAttribute("Count", item.Count)
                            )
                        )
                    ),
                    new XElement("AverageExecutionTimeByType",
                        avgExecutionByType.Select(item =>
                            new XElement("Type",
                                new XAttribute("Name", item.Type),
                                new XAttribute("AverageMilliseconds", Math.Round(item.AverageMs, 2))
                            )
                        )
                    ),
                    new XElement("FailedJobsByType",
                        failedByType.Select(item =>
                            new XElement("Type",
                                new XAttribute("Name", item.Type),
                                new XAttribute("Count", item.Count)
                            )
                        )
                    )
                )
            );

            int reportIndex;
            lock (reportLocker)
            {
                reportCounter++;
                reportIndex = ((reportCounter - 1) % 10) + 1;
            }

            string fileName = $"report_{reportIndex:D2}.xml";
            string path = Path.Combine(AppContext.BaseDirectory, fileName);
            report.Save(path);
        }

        public static (int, int, List<Job>) LoadData(string fileName = "SystemConfig.xml")
        {
            XDocument document = XDocument.Load(fileName);

            int workerCount = int.Parse(document.Root.Element("WorkerCount").Value);
            int maxQueueSize = int.Parse(document.Root.Element("MaxQueueSize").Value);

            List<Job> jobs = document.Root
                .Element("Jobs")
                .Elements("Job")
                .Select(x => new Job
                {
                    Id = Guid.NewGuid(),
                    Type = Enum.Parse<JobType>(x.Attribute("Type").Value),
                    Payload = x.Attribute("Payload").Value,
                    Priority = int.Parse(x.Attribute("Priority").Value)
                })
                .ToList();
            return (workerCount, maxQueueSize, jobs);
        }

        class JobExecutionInfo
        {
            public JobType Type { get; set; }
            public bool IsSuccess { get; set; }
            public double DurationMs { get; set; }
            public DateTime CompletedAt { get; set; }
        }
    }
}