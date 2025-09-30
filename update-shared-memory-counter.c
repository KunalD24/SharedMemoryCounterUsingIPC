// Implement a program where multiple worker processes update counters in shared memory and a master process aggregates results.
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <string.h>
#include <errno.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/wait.h>
#include <unistd.h>
#include <signal.h>
#include <time.h>

typedef struct {
    size_t num_workers;
    size_t increments_per_worker;
    _Atomic int workers_done;
    _Atomic long counters[1];
} ShmPayload;

static void die(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

int main(int argc, char *argv[])
{
    if(argc != 4){
        fprintf(stderr,"Usage: %s <num_worker> <increment_per_worker> <aggregate_interval_ms>\n",argv[0]);
        return EXIT_FAILURE;
    }

    size_t num_workers = strtoul(argv[1], NULL, 10);
    size_t increments = strtoul(argv[2], NULL, 10);
    int interval_ms = atoi(argv[3]);
    
    int shmid = shmget(IPC_PRIVATE, sizeof(ShmPayload), IPC_CREAT | 0600);

    if(shmid==-1)
    {
        die("shmget");
    }

    ShmPayload *payload = (ShmPayload *)shmat(shmid,NULL,0);
    if(payload==(void *)-1)
    {
        die("shmat master");
    }

    payload->num_workers = num_workers;
    payload->increments_per_worker = increments;
    atomic_store(&payload->workers_done, 0);

    for (size_t i = 0; i < num_workers; i++) 
    {
        atomic_store(&payload->counters[i], 0);
    }

    for(size_t j=0;j<num_workers;j++)
    {
        pid_t pid = fork();
        if(pid < 0)
        {
            die("fork");
        }
        if(pid==0)
        {
            ShmPayload *cp = (ShmPayload *)shmat(shmid,NULL,0);
            if(cp == (void *)-1)
            {
                die("shmat worker");
            }
            for(size_t i=0; i<increments; i++)
            {
                atomic_fetch_add(&cp->counters[j], 1);
            }

            atomic_fetch_add(&cp->workers_done, 1);

            if(shmdt(cp) == -1)
            {
                die("shmdt worker");
            }
            _exit(0);
        }
    }

    long last_sum = 0;
    struct timespec ts;
    while (1)
    {
        ts.tv_sec = interval_ms / 1000;
        ts.tv_nsec = (interval_ms % 1000) * 1000000L;
        nanosleep(&ts, NULL);

        long total = 0;
        for(size_t i = 0; i < num_workers; i++)
        {
            total += atomic_load(&payload->counters[i]);
        }
        if (total != last_sum)
        {
            printf("[Master] aggregate: total=%ld\n", total);
            last_sum = total;
        }
        if (atomic_load(&payload->workers_done) == (int)num_workers)
        {
            break;
        }
    }

    printf("Final counters per worker:\n");
    long final_total = 0;
    for(size_t i = 0;i < num_workers;i++)
    {
        long val = atomic_load(&payload->counters[i]);
        printf("  worker %zu: %ld\n", i, val);
        final_total += val;
    }
    printf("Final total = %ld (expected %ld)\n",final_total, num_workers * increments);

    for (size_t i = 0; i < num_workers; i++)
    {
        wait(NULL);
    }

    if (shmdt(payload) == -1)
    {
        die("shmdt master");
    }

    if (shmctl(shmid, IPC_RMID, NULL) == -1)
    {
        die("shmctl IPC_RMID");
    }
    return 0;
}