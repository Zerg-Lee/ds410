from mrjob.job import MRJob

class NotIphone6(MRJob):
    def mapper(self,key,line):
        words = line.split()
        for w in words:
            if len(w)>4:
                yield (w,1)
    def combiner(self,key,values):
        i = sum(values)
        yield (key,i)
    
    def reducer(self,key,values):
        i = sum(values)
        word = key
        if i>len(word):
            yield (word,i)

if __name__ == '__main__':
    NotIphone6.run()
