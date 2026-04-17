namespace ProcessingSystem
{
    class Job
    {
        public Guid Id { get; set; }
        public JobType Type { get; set; }
        public string Payload { get; set; }
        public int Priority { get; set; }

        public Job() { }

        public Job(JobType type, string payload, int priority)
        {
            Id = Guid.NewGuid();
            Type = type;
            Payload = payload;
            Priority = priority;
        }
    }

    enum JobType
    {
        Prime, IO
    }

    class JobHandle
    {
        public Guid Id { get; set; }
        public Task<int> Result { get; set; }
    }
}