from mrjob.job import MRJob

class NotFour(MRJob):
    def mapper(self,key,line):
        words = line.split()
        for w in words:
            if len(w) > 4:
                yield (w,1)
    
    def combiner(self,key,values):
        yield (key,sum(values))

    def reducer(self,key,values):
        yield (key,sum(values))

if __name__ == '__main__':
    NotFour.run() 
